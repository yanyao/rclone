// Package nfs provides an interface to NFS servers, speaking the NFSv3
// protocol directly so that no operating system mount is required.
//
// This backend is read only. NFSv4 servers which have NFSv3 disabled are not
// supported: NFSv4 dropped the separate MOUNT protocol and no longer uses the
// portmapper, so it needs a separate implementation.
package nfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"syscall"
	"time"

	nfsclient "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/config/configstruct"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/lib/encoder"
)

// errReadOnly is returned by every method which would modify the remote.
var errReadOnly = errors.New("nfs: remote is read only")

// currentID defaults an AUTH_UNIX credential to this process.
//
// Windows has no numeric ids and reports -1, which must not be sent on the
// wire as a very large unsigned value, so fall back to root there.
func currentID(id int) int {
	if id >= 0 {
		return id
	}
	return 0
}

// Register with Fs
func init() {
	fs.Register(&fs.RegInfo{
		Name:        "nfs",
		Description: "NFS (NFSv3, read only)",
		NewFs:       NewFs,
		Options: []fs.Option{{
			Name:      "host",
			Help:      "NFS server hostname or IP address.",
			Required:  true,
			Sensitive: true,
		}, {
			Name:     "export",
			Help:     "Path of the export on the server, e.g. \"/srv/nfs\".",
			Default:  "/",
			Required: true,
		}, {
			Name:     "uid",
			Help:     "UID sent as the AUTH_UNIX credential.\n\nLeave at -1 to send the uid of the current process.",
			Default:  -1,
			Advanced: true,
		}, {
			Name:     "gid",
			Help:     "GID sent as the AUTH_UNIX credential.\n\nLeave at -1 to send the gid of the current process.",
			Default:  -1,
			Advanced: true,
		}, {
			Name: "mount_port",
			Help: `Port of the MOUNT service.

Leave at 0 to discover it through the portmapper on port 111. Set this when
the portmapper is unavailable or blocked by a firewall.`,
			Default:  0,
			Advanced: true,
		}, {
			Name: "nfs_port",
			Help: `Port of the NFS service.

Leave at 0 to discover it through the portmapper on port 111. Set this when
the portmapper is unavailable or blocked by a firewall.`,
			Default:  0,
			Advanced: true,
		}, {
			Name: "privileged_port",
			Help: `Connect from a privileged source port (below 1024).

Exports carrying the default "secure" option reject connections from
unprivileged ports, but binding a privileged port requires root. Leave unset to
connect from a privileged port only when running as root.`,
			Default:  fs.Tristate{},
			Advanced: true,
		}, {
			Name: "skip_links",
			Help: `Don't warn about skipped symlinks and special files.

Symlinks and special files such as sockets and devices are always skipped
because they have no contents to copy. This flag silences the warning which
says so, as you explicitly acknowledge that they should be skipped.`,
			Default:  false,
			Advanced: true,
		}, {
			Name:     config.ConfigEncoding,
			Help:     config.ConfigEncodingHelp,
			Advanced: true,
			Default:  encoder.Display,
		}},
	})
}

// Options defines the configuration for this backend
type Options struct {
	Host           string               `config:"host"`
	Export         string               `config:"export"`
	UID            int                  `config:"uid"`
	GID            int                  `config:"gid"`
	MountPort      int                  `config:"mount_port"`
	NFSPort        int                  `config:"nfs_port"`
	PrivilegedPort fs.Tristate          `config:"privileged_port"`
	SkipLinks      bool                 `config:"skip_links"`
	Enc            encoder.MultiEncoder `config:"encoding"`
}

// Fs represents a remote NFS export
type Fs struct {
	name     string
	root     string
	opt      Options
	features *fs.Features
	target   *nfsclient.Target
	// privilegedPort is opt.PrivilegedPort resolved against who rclone runs as
	privilegedPort bool
	// mountClient is held open for the lifetime of the Fs so the server does
	// not drop the mount
	mountClient *rpc.Client
}

// Object describes a file on an NFS export
type Object struct {
	fs      *Fs
	remote  string
	size    int64
	modTime time.Time
}

// dialAttempts bounds the retries for a source port collision, see dialTCPRetry.
const dialAttempts = 10

// isAddrInUse reports whether err is a source port collision.
func isAddrInUse(err error) bool {
	if errors.Is(err, syscall.EADDRINUSE) {
		return true
	}
	// Windows reports this with a different errno and message
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "address already in use") ||
		strings.Contains(msg, "only one usage of each socket address")
}

// dialTCPRetry connects to addr, retrying source port collisions.
//
// The client library always binds a randomly chosen source port and seeds the
// generator from the current time, so two connections made in quick succession
// can pick the same port. It does not retry, so that is handled here.
func dialTCPRetry(addr string, privileged bool) (client *rpc.Client, err error) {
	for attempt := 0; attempt < dialAttempts; attempt++ {
		client, err = rpc.DialTCP("tcp", addr, privileged)
		if err == nil {
			return client, nil
		}
		if !isAddrInUse(err) {
			break
		}
	}
	return nil, err
}

// isNotExist reports whether err says the path is not there.
//
// A component of the path being a file rather than a directory means the path
// cannot exist either, and the server reports that as NFS3ERR_NOTDIR.
func isNotExist(err error) bool {
	if errors.Is(err, os.ErrNotExist) {
		return true
	}
	var nfsErr *nfsclient.Error
	return errors.As(err, &nfsErr) && nfsErr.ErrorNum == nfsclient.NFS3ErrNotDir
}

// Hints naming the setting to change, added to the errors which they explain.
const (
	nfsV3Hint        = "this backend speaks NFSv3 only, and an NFSv4 server with NFSv3 disabled cannot be used"
	explicitPortHint = "set mount_port and nfs_port to connect without the portmapper"
	insecureHint     = `either this client is not allowed by the export, or the export carries the default "secure" option and refuses the unprivileged source port - allow the client, add "insecure" to the export, or run rclone as root with privileged_port set`
)

// isWrongProgram reports whether the server does not offer the program and
// version which was called.
//
// The client library reports these as plain formatted errors, so the RPC
// status has to be recognised from the message.
func isWrongProgram(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "PROG_MISMATCH") || strings.Contains(msg, "PROG_UNAVAIL")
}

// isPermission reports whether err says the server refused access.
func isPermission(err error) bool {
	if errors.Is(err, os.ErrPermission) {
		return true
	}
	var nfsErr *nfsclient.Error
	return errors.As(err, &nfsErr) &&
		(nfsErr.ErrorNum == nfsclient.NFS3ErrAcces || nfsErr.ErrorNum == nfsclient.NFS3ErrPerm)
}

// translateError maps a client library error onto one which names what to
// change, leaving anything unrecognised alone.
//
// privileged says whether the source port was privileged, which decides how a
// refusal should be read: an export carrying the default "secure" option
// refuses an unprivileged port whoever the client is.
func translateError(err error, privileged bool) error {
	switch {
	case isPermission(err) && !privileged:
		return fmt.Errorf("server refused access - %s: %w", insecureHint, err)
	case isPermission(err):
		return fmt.Errorf("server refused access - check the export allows this client: %w", err)
	case isWrongProgram(err):
		return fmt.Errorf("%s: %w", nfsV3Hint, err)
	}
	return err
}

// dial connects to version vers of the program named name on the server, using
// port when non-zero and the portmapper otherwise.
func (f *Fs) dial(name string, prog, vers uint32, port int) (*rpc.Client, error) {
	if port == 0 {
		pm, err := rpc.DialPortmapper("tcp", f.opt.Host)
		if err != nil {
			return nil, fmt.Errorf("failed to reach the portmapper on %s:%d - %s: %w", f.opt.Host, rpc.PmapPort, explicitPortHint, err)
		}
		defer pm.Close()
		port, err = pm.Getport(rpc.Mapping{
			Prog: prog,
			Vers: vers,
			Prot: rpc.IPProtoTCP,
		})
		if err != nil {
			return nil, fmt.Errorf("failed to ask the portmapper on %s:%d for the %s port - %s: %w", f.opt.Host, rpc.PmapPort, name, explicitPortHint, err)
		}
		// The portmapper answers with port 0 when nothing is registered under
		// that program and version, which is what an NFSv4 only server does
		if port == 0 {
			return nil, fmt.Errorf("server %s has no %s version %d registered with its portmapper - %s", f.opt.Host, name, vers, nfsV3Hint)
		}
	}
	client, err := dialTCPRetry(fmt.Sprintf("%s:%d", f.opt.Host, port), f.privilegedPort)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to %s:%d: %w", f.opt.Host, port, err)
	}
	return client, nil
}

// mountStatusError describes a refused MOUNT in terms of the setting to change.
//
// A refusal for lack of permission is left to translateError, which says the
// same thing wherever the server refuses access.
//
// The MNT3ERR_* statuses share their numbers with the NFS3ERR_* ones, which is
// why the NFS3 constants are used to name them here.
func mountStatusError(status uint32, export string) error {
	err := nfsclient.NFS3Error(status)
	switch status {
	case nfsclient.NFS3ErrNoEnt:
		return fmt.Errorf("server has no export %q - check the export setting: %w", export, err)
	case nfsclient.NFS3ErrNotDir:
		return fmt.Errorf("export %q is not a directory on the server - check the export setting: %w", export, err)
	}
	return fmt.Errorf("server refused to mount %q: %w", export, err)
}

// mount performs the MOUNT MNT call and returns the root file handle.
//
// The client library's own Mount helper binds the resulting target to the same
// connection it made the MOUNT call on, which would force the MOUNT and NFS
// services onto one port. Real servers run mountd and nfsd on different ports,
// so the call is made directly here.
func mount(client *rpc.Client, export string, auth rpc.Auth) ([]byte, error) {
	type mountArgs struct {
		rpc.Header
		Dirpath string
	}
	res, err := client.Call(&mountArgs{
		rpc.Header{
			Rpcvers: 2,
			Prog:    nfsclient.MountProg,
			Vers:    nfsclient.MountVers,
			Proc:    nfsclient.MountProc3MNT,
			Cred:    auth,
			Verf:    rpc.AuthNull,
		},
		export,
	})
	if err != nil {
		return nil, err
	}
	status, err := xdr.ReadUint32(res)
	if err != nil {
		return nil, err
	}
	if status != nfsclient.MNT3Ok {
		return nil, mountStatusError(status, export)
	}
	fh, err := xdr.ReadOpaque(res)
	if err != nil {
		return nil, err
	}
	// The accepted auth flavours follow the handle and are not used here
	_, _ = xdr.ReadUint32List(res)
	return fh, nil
}

// NewFs constructs an Fs from the path, container:path
func NewFs(ctx context.Context, name, root string, m configmap.Mapper) (fs.Fs, error) {
	opt := new(Options)
	if err := configstruct.Set(m, opt); err != nil {
		return nil, err
	}

	f := &Fs{
		name:           name,
		root:           strings.Trim(root, "/"),
		opt:            *opt,
		privilegedPort: opt.PrivilegedPort.Value,
	}
	if !opt.PrivilegedPort.Valid {
		f.privilegedPort = currentID(os.Getuid()) == 0
	}
	f.features = (&fs.Features{
		CanHaveEmptyDirectories: true,
	}).Fill(ctx, f)

	hostname, err := os.Hostname()
	if err != nil {
		hostname = "rclone"
	}
	// The export decides what the credential may read, so the ids of the
	// process are sent unless the config names others
	uid, gid := opt.UID, opt.GID
	if uid < 0 {
		uid = currentID(os.Getuid())
	}
	if gid < 0 {
		gid = currentID(os.Getgid())
	}
	auth := rpc.NewAuthUnix(hostname, uint32(uid), uint32(gid)).Auth()

	f.mountClient, err = f.dial("MOUNT", nfsclient.MountProg, nfsclient.MountVers, opt.MountPort)
	if err != nil {
		return nil, err
	}
	fh, err := mount(f.mountClient, opt.Export, auth)
	if err != nil {
		f.mountClient.Close()
		return nil, translateError(err, f.privilegedPort)
	}

	nfsConn, err := f.dial("NFS", nfsclient.Nfs3Prog, nfsclient.Nfs3Vers, opt.NFSPort)
	if err != nil {
		f.mountClient.Close()
		return nil, err
	}
	f.target, err = nfsclient.NewTargetWithClient(nfsConn, auth, fh, opt.Export, 0)
	if err != nil {
		nfsConn.Close()
		f.mountClient.Close()
		return nil, translateError(err, f.privilegedPort)
	}

	// A root naming a file means the caller wants that one file, and rclone
	// expects an Fs for the directory holding it. A root which is not there at
	// all is left alone: making an Fs for it has to keep working.
	if f.root != "" {
		attr, err := f.lookupAttr(f.fullPath(""))
		if err == nil && attr.Type == nfsclient.NF3Reg {
			f.root = path.Dir(f.root)
			if f.root == "." {
				f.root = ""
			}
			return f, fs.ErrorIsFile
		}
	}

	return f, nil
}

// Name of the remote (as passed into NewFs)
func (f *Fs) Name() string { return f.name }

// Root of the remote (as passed into NewFs)
func (f *Fs) Root() string { return f.root }

// String converts this Fs to a string
func (f *Fs) String() string {
	return fmt.Sprintf("nfs://%s%s/%s", f.opt.Host, path.Join("/", f.opt.Export), f.root)
}

// Features returns the optional features of this Fs
func (f *Fs) Features() *fs.Features { return f.features }

// Precision of the ModTimes in this Fs
//
// NFSv3 carries nanoseconds, but the resolution actually stored is a property
// of the server's filesystem and the protocol offers no way to ask which, so
// the coarsest a server may have is claimed to avoid spurious retransfers.
func (f *Fs) Precision() time.Duration { return time.Second }

// Hashes returns the supported hash types of the Fs
//
// NFS has no checksums, so rclone falls back to comparing size and modification time.
func (f *Fs) Hashes() hash.Set { return hash.Set(hash.None) }

// logSkipped says why an entry of NFSv3 type typ has no contents to copy.
//
// Symlinks are skipped rather than followed, matching what the local backend
// does by default: reading one as a file would copy the path it points at as
// the contents, and following it would need the loop and dangling target
// handling that -L/--copy-links brings with it.
func (f *Fs) logSkipped(remote string, typ uint32) {
	if f.opt.SkipLinks {
		return
	}
	if typ == nfsclient.NF3Lnk {
		fs.Logf(remote, "Skipping symlink: this backend cannot follow links")
	} else {
		fs.Logf(remote, "Skipping non file/directory")
	}
}

// fullPath maps a remote within this Fs to a path within the export
func (f *Fs) fullPath(remote string) string {
	full := path.Join(f.root, remote)
	if full == "" {
		return "."
	}
	return f.opt.Enc.FromStandardPath(full)
}

// lookupAttr returns the attributes the server holds for a path within the
// export, without following a symlink it names.
func (f *Fs) lookupAttr(fullPath string) (*nfsclient.Fattr, error) {
	info, _, err := f.target.Lookup(fullPath)
	if err != nil {
		return nil, err
	}
	attr, ok := info.(*nfsclient.Fattr)
	if !ok {
		return nil, fmt.Errorf("server sent unexpected attributes of type %T", info)
	}
	return attr, nil
}

// entryAttr returns the attributes of an entry of dir, asking the server for
// them when the listing did not carry them.
//
// READDIRPLUS attributes are optional, and an entry without them would
// otherwise look like an empty regular file whatever it really is.
func (f *Fs) entryAttr(dir string, entry *nfsclient.EntryPlus) (*nfsclient.Fattr, error) {
	if entry.Attr.IsSet {
		return &entry.Attr.Attr, nil
	}
	return f.lookupAttr(path.Join(f.fullPath(dir), entry.FileName))
}

// List the objects and directories in dir into entries
//
// This issues a single READDIRPLUS, which returns each name together with its
// attributes, so no extra lookup is needed per entry.
func (f *Fs) List(ctx context.Context, dir string) (entries fs.DirEntries, err error) {
	dirEntries, err := f.target.ReadDirPlus(f.fullPath(dir))
	if err != nil {
		if isNotExist(err) {
			return nil, fs.ErrorDirNotFound
		}
		return nil, fmt.Errorf("failed to list %q: %w", dir, translateError(err, f.privilegedPort))
	}
	for _, entry := range dirEntries {
		// The server lists the directory itself and its parent; rclone must not see them
		if entry.FileName == "." || entry.FileName == ".." {
			continue
		}
		remote := path.Join(dir, f.opt.Enc.ToStandardName(entry.FileName))
		attr, err := f.entryAttr(dir, entry)
		if err != nil {
			fs.Errorf(remote, "Skipping entry: failed to read its attributes: %v", err)
			continue
		}
		switch attr.Type {
		case nfsclient.NF3Dir:
			entries = append(entries, fs.NewDir(remote, attr.ModTime()))
		case nfsclient.NF3Reg:
			entries = append(entries, f.newObject(remote, attr))
		default:
			f.logSkipped(remote, attr.Type)
		}
	}
	return entries, nil
}

// NewObject finds the Object at remote
//
// It returns fs.ErrorObjectNotFound if the path, or any directory on the way
// to it, does not exist, and fs.ErrorIsDir if the path is a directory.
func (f *Fs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	attr, err := f.lookupAttr(f.fullPath(remote))
	if err != nil {
		if isNotExist(err) {
			return nil, fs.ErrorObjectNotFound
		}
		return nil, translateError(err, f.privilegedPort)
	}
	switch attr.Type {
	case nfsclient.NF3Dir:
		return nil, fs.ErrorIsDir
	case nfsclient.NF3Reg:
		return f.newObject(remote, attr), nil
	}
	// Anything else is skipped wherever rclone meets it, so it has to be
	// invisible here too rather than reported as a file
	f.logSkipped(remote, attr.Type)
	return nil, fs.ErrorObjectNotFound
}

// newObject makes an Object from the attributes the server returned for it
func (f *Fs) newObject(remote string, info os.FileInfo) *Object {
	return &Object{
		fs:      f,
		remote:  remote,
		size:    info.Size(),
		modTime: info.ModTime(),
	}
}

// Put is not supported: this backend is read only
func (f *Fs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	return nil, errReadOnly
}

// Mkdir is not supported: this backend is read only
func (f *Fs) Mkdir(ctx context.Context, dir string) error { return errReadOnly }

// Rmdir is not supported: this backend is read only
func (f *Fs) Rmdir(ctx context.Context, dir string) error { return errReadOnly }

// Shutdown closes the connections to the server
func (f *Fs) Shutdown(ctx context.Context) error {
	if f.target != nil {
		f.target.Close()
	}
	if f.mountClient != nil {
		f.mountClient.Close()
	}
	return nil
}

// Fs returns read only access to the Fs that this object is part of
func (o *Object) Fs() fs.Info { return o.fs }

// Remote returns the remote path
func (o *Object) Remote() string { return o.remote }

// String returns a description of the Object
func (o *Object) String() string {
	if o == nil {
		return "<nil>"
	}
	return o.remote
}

// Size returns the size of the file in bytes
func (o *Object) Size() int64 { return o.size }

// ModTime returns the modification time of the object
func (o *Object) ModTime(ctx context.Context) time.Time { return o.modTime }

// Storable says whether this object can be stored
func (o *Object) Storable() bool { return true }

// Hash is unsupported: NFS has no checksums
func (o *Object) Hash(ctx context.Context, t hash.Type) (string, error) {
	return "", hash.ErrUnsupported
}

// Open opens the file for read, honouring the Seek and Range options
func (o *Object) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	var offset, limit int64 = 0, -1
	for _, option := range options {
		switch x := option.(type) {
		case *fs.SeekOption:
			offset = x.Offset
		case *fs.RangeOption:
			offset, limit = x.Decode(o.Size())
		default:
			if option.Mandatory() {
				fs.Logf(o, "Unsupported mandatory option: %v", option)
			}
		}
	}
	if limit < 0 {
		limit = o.size - offset
	}
	if limit < 0 {
		limit = 0
	}
	file, err := o.fs.target.Open(o.fs.fullPath(o.remote))
	if err != nil {
		if isNotExist(err) {
			return nil, fs.ErrorObjectNotFound
		}
		return nil, translateError(err, o.fs.privilegedPort)
	}
	// The file handle holds no state on the server and shares the connection
	// owned by the Fs, so there is nothing to release. The library's own Close
	// sends a COMMIT, which a read only export would refuse.
	return io.NopCloser(io.NewSectionReader(file, offset, limit)), nil
}

// SetModTime is not supported: this backend is read only
func (o *Object) SetModTime(ctx context.Context, t time.Time) error { return errReadOnly }

// Update is not supported: this backend is read only
func (o *Object) Update(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) error {
	return errReadOnly
}

// Remove is not supported: this backend is read only
func (o *Object) Remove(ctx context.Context) error { return errReadOnly }

// Check the interfaces are satisfied
var (
	_ fs.Fs         = (*Fs)(nil)
	_ fs.Shutdowner = (*Fs)(nil)
	_ fs.Object     = (*Object)(nil)
)
