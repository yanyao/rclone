// Test the NFS backend against an in-process NFSv3 server.
//
// The server is provided by willscott/go-nfs, which rclone already depends on
// for "rclone serve nfs". Running it in-process means these tests need no
// Docker, no root and no external NFS server, and they run on any platform.
//
// Note that the in-process server does not register with the portmapper, so
// every test here exercises the explicit mount_port/nfs_port configuration.
package nfs_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	billy "github.com/go-git/go-billy/v5"
	nfsserver "github.com/willscott/go-nfs"
	nfsclient "github.com/willscott/go-nfs-client/nfs"
	nfshelper "github.com/willscott/go-nfs/helpers"
	"github.com/willscott/go-nfs/helpers/memfs"

	"github.com/rclone/rclone/backend/local"
	"github.com/rclone/rclone/backend/nfs"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/accounting"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/hash"
	rclonesync "github.com/rclone/rclone/fs/sync"
	"github.com/rclone/rclone/fs/walk"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// countingFS counts the directory reads the server makes on behalf of a client.
type countingFS struct {
	billy.Filesystem
	mu       sync.Mutex
	readDirs int
}

func (c *countingFS) ReadDir(path string) ([]os.FileInfo, error) {
	c.mu.Lock()
	c.readDirs++
	c.mu.Unlock()
	return c.Filesystem.ReadDir(path)
}

func (c *countingFS) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.readDirs
}

// startTestServer serves bfs over NFSv3 on a random loopback port.
func startTestServer(t *testing.T, bfs billy.Filesystem) (host string, port int) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	handler := nfshelper.NewNullAuthHandler(bfs)
	cache := nfshelper.NewCachingHandler(handler, 1024)
	go func() {
		// Serve returns when the listener is closed at test cleanup
		_ = nfsserver.Serve(listener, cache)
	}()

	return "127.0.0.1", listener.Addr().(*net.TCPAddr).Port
}

// newTestFs serves files over NFS and returns an Fs rooted at root.
//
// files maps slash separated paths to their contents. Parent directories are
// created automatically; a path ending in "/" creates an empty directory.
func newTestFs(t *testing.T, root string, files map[string]string) fs.Fs {
	t.Helper()
	return newTestFsOn(t, populate(t, files), root)
}

// populate returns an in memory filesystem holding files, in the form
// newTestFs documents.
func populate(t *testing.T, files map[string]string) billy.Filesystem {
	t.Helper()
	bfs := memfs.New()
	for name, content := range files {
		if strings.HasSuffix(name, "/") {
			require.NoError(t, bfs.MkdirAll(strings.TrimSuffix(name, "/"), 0o755))
			continue
		}
		if dir := path.Dir(name); dir != "." {
			require.NoError(t, bfs.MkdirAll(dir, 0o755))
		}
		file, err := bfs.Create(name)
		require.NoError(t, err)
		_, err = file.Write([]byte(content))
		require.NoError(t, err)
		require.NoError(t, file.Close())
	}
	return bfs
}

// newTestFsOn serves bfs over NFS and returns an Fs rooted at root within it.
func newTestFsOn(t *testing.T, bfs billy.Filesystem, root string) fs.Fs {
	t.Helper()
	f, err := tryNewTestFs(t, bfs, root)
	require.NoError(t, err)
	return f
}

// tryNewTestFs serves bfs over NFS and returns whatever NewFs made of root,
// error and all, which is what the sentinel it reports has to be checked on.
func tryNewTestFs(t *testing.T, bfs billy.Filesystem, root string) (fs.Fs, error) {
	t.Helper()
	host, port := startTestServer(t, bfs)
	return nfs.NewFs(context.Background(), "nfstest", root, configmap.Simple{
		"host":       host,
		"export":     "/",
		"mount_port": strconv.Itoa(port),
		"nfs_port":   strconv.Itoa(port),
	})
}

// names returns the sorted remotes of entries, with directories suffixed by "/".
func names(entries fs.DirEntries) []string {
	out := make([]string, 0, len(entries))
	for _, entry := range entries {
		name := entry.Remote()
		if _, isDir := entry.(fs.Directory); isDir {
			name += "/"
		}
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

func TestListRoot(t *testing.T) {
	f := newTestFs(t, "", map[string]string{
		"file1.txt":     "hello",
		"sub/file2.txt": "world!",
	})

	entries, err := f.List(context.Background(), "")
	require.NoError(t, err)
	assert.Equal(t, []string{"file1.txt", "sub/"}, names(entries))
}

func TestListReportsSizeAndModTime(t *testing.T) {
	before := time.Now().Add(-time.Minute)
	f := newTestFs(t, "", map[string]string{"file1.txt": "hello"})
	after := time.Now().Add(time.Minute)

	entries, err := f.List(context.Background(), "")
	require.NoError(t, err)
	require.Len(t, entries, 1)

	obj, ok := entries[0].(fs.Object)
	require.True(t, ok, "expected a file object, got %T", entries[0])
	assert.Equal(t, int64(5), obj.Size())

	// A precise modification time needs a server that supports setting it;
	// what matters here is that a real time is decoded rather than zero.
	modTime := obj.ModTime(context.Background())
	assert.True(t, modTime.After(before) && modTime.Before(after),
		"modTime %v out of range [%v, %v]", modTime, before, after)
}

func TestListDistinguishesFilesFromDirectories(t *testing.T) {
	f := newTestFs(t, "", map[string]string{
		"afile.txt": "x",
		"adir/":     "",
	})

	entries, err := f.List(context.Background(), "")
	require.NoError(t, err)
	require.Len(t, entries, 2)

	byName := map[string]fs.DirEntry{}
	for _, entry := range entries {
		byName[entry.Remote()] = entry
	}
	_, isDir := byName["adir"].(fs.Directory)
	assert.True(t, isDir, "adir should be a directory, got %T", byName["adir"])
	_, isObject := byName["afile.txt"].(fs.Object)
	assert.True(t, isObject, "afile.txt should be an object, got %T", byName["afile.txt"])
}

func TestListExcludesDotEntries(t *testing.T) {
	f := newTestFs(t, "", map[string]string{"only.txt": "x"})

	entries, err := f.List(context.Background(), "")
	require.NoError(t, err)
	assert.Equal(t, []string{"only.txt"}, names(entries))
}

func TestListSubdirectory(t *testing.T) {
	f := newTestFs(t, "", map[string]string{
		"sub/inner.txt": "data",
		"outside.txt":   "no",
	})

	entries, err := f.List(context.Background(), "sub")
	require.NoError(t, err)
	assert.Equal(t, []string{"sub/inner.txt"}, names(entries))
}

func TestListNestedDirectories(t *testing.T) {
	f := newTestFs(t, "", map[string]string{"a/b/c/deep.txt": "deep"})
	ctx := context.Background()

	for _, want := range []struct{ dir, entry string }{
		{"", "a/"},
		{"a", "a/b/"},
		{"a/b", "a/b/c/"},
		{"a/b/c", "a/b/c/deep.txt"},
	} {
		entries, err := f.List(ctx, want.dir)
		require.NoError(t, err, "listing %q", want.dir)
		assert.Equal(t, []string{want.entry}, names(entries), "listing %q", want.dir)
	}
}

func TestListEmptyDirectory(t *testing.T) {
	f := newTestFs(t, "", map[string]string{"empty/": ""})

	entries, err := f.List(context.Background(), "empty")
	require.NoError(t, err)
	assert.Empty(t, entries)
}

func TestListSpecialCharacterNames(t *testing.T) {
	special := []string{"空间.txt", "with space.txt", "quote'name.txt", "ümlaut.txt"}
	files := map[string]string{}
	for _, name := range special {
		files[name] = "x"
	}
	f := newTestFs(t, "", files)

	entries, err := f.List(context.Background(), "")
	require.NoError(t, err)
	want := append([]string{}, special...)
	sort.Strings(want)
	assert.Equal(t, want, names(entries))
}

func TestRootedAtSubdirectory(t *testing.T) {
	f := newTestFs(t, "sub", map[string]string{"sub/inner.txt": "data"})

	entries, err := f.List(context.Background(), "")
	require.NoError(t, err)
	assert.Equal(t, []string{"inner.txt"}, names(entries))
}

func TestWriteOperationsAreRejected(t *testing.T) {
	f := newTestFs(t, "", map[string]string{"file1.txt": "hello"})
	ctx := context.Background()

	t.Run("Mkdir", func(t *testing.T) {
		err := f.Mkdir(ctx, "newdir")
		require.Error(t, err)
		assert.Contains(t, strings.ToLower(err.Error()), "read only")
	})

	t.Run("Rmdir", func(t *testing.T) {
		err := f.Rmdir(ctx, "")
		require.Error(t, err)
		assert.Contains(t, strings.ToLower(err.Error()), "read only")
	})

	t.Run("Put", func(t *testing.T) {
		_, err := f.Put(ctx, strings.NewReader("x"), nil)
		require.Error(t, err)
		assert.Contains(t, strings.ToLower(err.Error()), "read only")
	})
}

func TestHashesUnsupported(t *testing.T) {
	f := newTestFs(t, "", nil)
	assert.Equal(t, hash.Set(hash.None), f.Hashes())
}

func TestFsIdentity(t *testing.T) {
	f := newTestFs(t, "sub", map[string]string{"sub/": ""})
	assert.Equal(t, "nfstest", f.Name())
	assert.Equal(t, "sub", f.Root())
	assert.NotEmpty(t, f.String())
}

// TestListIssuesOneReadDirPerDirectory checks that listing uses READDIRPLUS,
// which carries the attributes of every entry, rather than following up with a
// lookup per entry.
func TestListIssuesOneReadDirPerDirectory(t *testing.T) {
	bfs := memfs.New()
	for _, name := range []string{"a.txt", "b.txt", "c.txt", "d.txt", "e.txt"} {
		file, err := bfs.Create(name)
		require.NoError(t, err)
		require.NoError(t, file.Close())
	}
	counting := &countingFS{Filesystem: bfs}
	f := newTestFsOn(t, counting, "")

	before := counting.count()
	entries, err := f.List(context.Background(), "")
	require.NoError(t, err)
	require.Len(t, entries, 5)

	assert.Equal(t, 1, counting.count()-before,
		"listing a directory of 5 files should read it once")
}

func TestNewObject(t *testing.T) {
	f := newTestFs(t, "", map[string]string{"dir/file.txt": "hello"})

	obj, err := f.NewObject(context.Background(), "dir/file.txt")
	require.NoError(t, err)
	assert.Equal(t, "dir/file.txt", obj.Remote())
	assert.Equal(t, int64(5), obj.Size())
	assert.False(t, obj.ModTime(context.Background()).IsZero())
}

// TestNewObjectMatchesList checks that a single path query reports the same
// metadata as the same file seen through a listing.
func TestNewObjectMatchesList(t *testing.T) {
	f := newTestFs(t, "", map[string]string{"file.txt": "some data"})

	entries, err := f.List(context.Background(), "")
	require.NoError(t, err)
	require.Len(t, entries, 1)
	listed, ok := entries[0].(fs.Object)
	require.True(t, ok)

	obj, err := f.NewObject(context.Background(), "file.txt")
	require.NoError(t, err)
	assert.Equal(t, listed.Remote(), obj.Remote())
	assert.Equal(t, listed.Size(), obj.Size())
	assert.True(t, listed.ModTime(context.Background()).Equal(obj.ModTime(context.Background())))
}

func TestNewObjectOnDirectory(t *testing.T) {
	f := newTestFs(t, "", map[string]string{"dir/file.txt": "hello"})

	_, err := f.NewObject(context.Background(), "dir")
	assert.Equal(t, fs.ErrorIsDir, err)
}

func TestNewObjectNotFound(t *testing.T) {
	f := newTestFs(t, "", map[string]string{"dir/file.txt": "hello"})

	_, err := f.NewObject(context.Background(), "dir/missing.txt")
	assert.Equal(t, fs.ErrorObjectNotFound, err)
}

func TestNewObjectParentNotFound(t *testing.T) {
	f := newTestFs(t, "", map[string]string{"dir/file.txt": "hello"})

	_, err := f.NewObject(context.Background(), "missing/missing.txt")
	assert.Equal(t, fs.ErrorObjectNotFound, err)
}

// TestNewObjectParentIsAFile checks a path whose parent component is a file,
// which the server rejects with NFS3ERR_NOTDIR rather than NFS3ERR_NOENT.
func TestNewObjectParentIsAFile(t *testing.T) {
	f := newTestFs(t, "", map[string]string{"file.txt": "hello"})

	_, err := f.NewObject(context.Background(), "file.txt/child.txt")
	assert.Equal(t, fs.ErrorObjectNotFound, err)
}

// TestNewObjectDoesNotListDirectory checks that a single path query costs one
// lookup chain and does not enumerate the containing directory, which matters
// in directories with thousands of entries.
func TestNewObjectDoesNotListDirectory(t *testing.T) {
	bfs := memfs.New()
	require.NoError(t, bfs.MkdirAll("dir", 0o755))
	file, err := bfs.Create("dir/file.txt")
	require.NoError(t, err)
	require.NoError(t, file.Close())
	counting := &countingFS{Filesystem: bfs}
	f := newTestFsOn(t, counting, "")

	before := counting.count()
	_, err = f.NewObject(context.Background(), "dir/file.txt")
	require.NoError(t, err)
	assert.Equal(t, 0, counting.count()-before,
		"a single path query should not list its directory")
}

// TestListMissingDirectory checks that a missing directory reports rclone's
// standard sentinel, which callers such as "lsjson --stat" rely on to tell a
// missing path from a protocol failure.
func TestListMissingDirectory(t *testing.T) {
	f := newTestFs(t, "", map[string]string{"dir/file.txt": "hello"})

	_, err := f.List(context.Background(), "missing")
	assert.Equal(t, fs.ErrorDirNotFound, err)
}

// TestListPathIsAFile checks the same for a path whose parent is a file, which
// the server reports as NFS3ERR_NOTDIR rather than NFS3ERR_NOENT.
func TestListPathIsAFile(t *testing.T) {
	f := newTestFs(t, "", map[string]string{"file.txt": "hello"})

	_, err := f.List(context.Background(), "file.txt/sub")
	assert.Equal(t, fs.ErrorDirNotFound, err)
}

// readObject opens remote with options and returns its contents.
func readObject(t *testing.T, f fs.Fs, remote string, options ...fs.OpenOption) []byte {
	t.Helper()
	obj, err := f.NewObject(context.Background(), remote)
	require.NoError(t, err)
	in, err := obj.Open(context.Background(), options...)
	require.NoError(t, err)
	data, err := io.ReadAll(in)
	require.NoError(t, err)
	require.NoError(t, in.Close())
	return data
}

func TestOpen(t *testing.T) {
	f := newTestFs(t, "", map[string]string{"dir/file.txt": "hello world"})
	assert.Equal(t, "hello world", string(readObject(t, f, "dir/file.txt")))
}

func TestOpenEmptyFile(t *testing.T) {
	f := newTestFs(t, "", map[string]string{"empty.txt": ""})
	assert.Empty(t, readObject(t, f, "empty.txt"))
	assert.Empty(t, readObject(t, f, "empty.txt", &fs.SeekOption{Offset: 0}))
}

// testContent returns size bytes which differ at every offset, so a read
// returning the wrong part of the file cannot go unnoticed.
func testContent(size int) string {
	out := make([]byte, size)
	for i := range out {
		out[i] = byte(i%251 + 1)
	}
	return string(out)
}

// TestOpenLargeFile reads a file bigger than the server's maximum read size,
// so the read has to be split over several NFS READ calls.
func TestOpenLargeFile(t *testing.T) {
	content := testContent(3*1024*1024 + 1234)
	f := newTestFs(t, "", map[string]string{"big.bin": content})
	assert.Equal(t, content, string(readObject(t, f, "big.bin")))
}

func TestOpenRange(t *testing.T) {
	content := testContent(200000)
	f := newTestFs(t, "", map[string]string{"big.bin": content})

	got := readObject(t, f, "big.bin", &fs.RangeOption{Start: 100, End: 149})
	assert.Equal(t, content[100:150], string(got))
}

func TestOpenRangeToEnd(t *testing.T) {
	content := testContent(200000)
	f := newTestFs(t, "", map[string]string{"big.bin": content})

	got := readObject(t, f, "big.bin", &fs.RangeOption{Start: 199000, End: -1})
	assert.Equal(t, content[199000:], string(got))
}

func TestOpenSeek(t *testing.T) {
	content := testContent(70000)
	f := newTestFs(t, "", map[string]string{"big.bin": content})

	got := readObject(t, f, "big.bin", &fs.SeekOption{Offset: 65536})
	assert.Equal(t, content[65536:], string(got))
}

// TestOpenRangePastEndOfFile checks a range starting beyond the last byte,
// which rclone can ask for when resuming a transfer.
func TestOpenRangePastEndOfFile(t *testing.T) {
	f := newTestFs(t, "", map[string]string{"file.txt": "hello"})
	assert.Empty(t, readObject(t, f, "file.txt", &fs.RangeOption{Start: 5, End: -1}))
}

// TestOpenLeavesFsUsable checks that reads do not consume the connection they
// share with the rest of the Fs.
func TestOpenLeavesFsUsable(t *testing.T) {
	f := newTestFs(t, "", map[string]string{"file.txt": "hello"})

	for range 20 {
		assert.Equal(t, "hello", string(readObject(t, f, "file.txt")))
	}
	entries, err := f.List(context.Background(), "")
	require.NoError(t, err)
	assert.Equal(t, []string{"file.txt"}, names(entries))
}

func TestObjectWriteOperationsAreRejected(t *testing.T) {
	f := newTestFs(t, "", map[string]string{"file.txt": "hello"})
	obj, err := f.NewObject(context.Background(), "file.txt")
	require.NoError(t, err)
	ctx := context.Background()

	t.Run("Update", func(t *testing.T) {
		err := obj.Update(ctx, strings.NewReader("new"), obj)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "read only")
	})
	t.Run("Remove", func(t *testing.T) {
		err := obj.Remove(ctx)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "read only")
	})
	t.Run("SetModTime", func(t *testing.T) {
		err := obj.SetModTime(ctx, time.Now())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "read only")
	})
}

// TestCopyToLocal exercises the backend the way "rclone copy" does, checking
// that a whole directory arrives with its contents and sizes intact.
func TestCopyToLocal(t *testing.T) {
	content := testContent(2*1024*1024 + 7)
	want := map[string]string{
		"dir/small.txt": "hello world",
		"dir/big.bin":   content,
		"dir/empty.txt": "",
	}
	f := newTestFs(t, "", want)
	ctx := context.Background()
	dstPath := t.TempDir()
	dst, err := local.NewFs(ctx, "local", dstPath, configmap.Simple{})
	require.NoError(t, err)

	require.NoError(t, rclonesync.CopyDir(ctx, dst, f, false))

	for name, content := range want {
		got, err := os.ReadFile(filepath.Join(dstPath, filepath.FromSlash(name)))
		require.NoError(t, err, name)
		assert.Equal(t, len(content), len(got), name)
		// Compared without assert.Equal so a mismatch does not print megabytes
		assert.True(t, content == string(got), name)
	}
}

// RPC over TCP frames each message with a length carrying a last fragment flag.
const (
	rpcFragmentLength = 0x7fffffff
	rpcLastFragment   = 0x80000000
)

// rpcReply is the reply a fakeRPCServer sends: an RPC accept status, followed
// by payload as the body of the reply.
type rpcReply struct {
	acceptStatus uint32
	payload      []byte
}

// mountStatusReply is the reply of a MOUNT MNT call which failed with status.
func mountStatusReply(status uint32) rpcReply {
	payload := make([]byte, 4)
	binary.BigEndian.PutUint32(payload, status)
	return rpcReply{payload: payload}
}

// mountOKReply is a successful MOUNT MNT reply, carrying a file handle and the
// single AUTH_UNIX flavour.
func mountOKReply() rpcReply {
	payload := new(bytes.Buffer)
	for _, word := range []uint32{
		0, // MNT3_OK
		8, // file handle length
	} {
		_ = binary.Write(payload, binary.BigEndian, word)
	}
	payload.Write(make([]byte, 8))
	for _, word := range []uint32{
		1, // one accepted auth flavour follows
		1, // AUTH_UNIX
	} {
		_ = binary.Write(payload, binary.BigEndian, word)
	}
	return rpcReply{payload: payload.Bytes()}
}

// nfsStatusReply is the reply of an NFS call which failed with status.
func nfsStatusReply(status uint32) rpcReply {
	payload := make([]byte, 4)
	binary.BigEndian.PutUint32(payload, status)
	return rpcReply{payload: payload}
}

// startFakeRPCServer answers every RPC call with reply.
//
// It is enough of a server to exercise the failures which cannot be provoked
// from the real in-process server, such as an export the server will not hand
// out or a server which does not speak version 3 of the protocol.
func startFakeRPCServer(t *testing.T, replies map[uint32]rpcReply) (host string, port int) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go serveFakeRPC(conn, replies)
		}
	}()
	return "127.0.0.1", listener.Addr().(*net.TCPAddr).Port
}

// serveFakeRPC answers each record framed call on conn with the reply chosen
// by the RPC program the call was made to.
func serveFakeRPC(conn net.Conn, replies map[uint32]rpcReply) {
	defer func() { _ = conn.Close() }()
	for {
		var header uint32
		if err := binary.Read(conn, binary.BigEndian, &header); err != nil {
			return
		}
		call := make([]byte, header&rpcFragmentLength)
		if _, err := io.ReadFull(conn, call); err != nil {
			return
		}
		// The program number is the fourth word of the call, after the xid,
		// the message type and the RPC version
		reply := replies[binary.BigEndian.Uint32(call[12:16])]
		body := new(bytes.Buffer)
		// xid, echoed back so the client matches the reply to its call
		body.Write(call[:4])
		for _, word := range []uint32{
			1, // message type: reply
			0, // reply status: accepted
			0, // verifier flavour: none
			0, // verifier length
			reply.acceptStatus,
		} {
			_ = binary.Write(body, binary.BigEndian, word)
		}
		body.Write(reply.payload)
		if err := binary.Write(conn, binary.BigEndian, uint32(body.Len())|rpcLastFragment); err != nil {
			return
		}
		if _, err := conn.Write(body.Bytes()); err != nil {
			return
		}
	}
}

// newFsOnFakeServer connects to a fakeRPCServer and returns the error.
func newFsOnFakeServer(t *testing.T, replies map[uint32]rpcReply, opts configmap.Simple) error {
	t.Helper()
	host, port := startFakeRPCServer(t, replies)
	config := configmap.Simple{
		"host":       host,
		"export":     "/export",
		"mount_port": strconv.Itoa(port),
		"nfs_port":   strconv.Itoa(port),
	}
	for k, v := range opts {
		config[k] = v
	}
	_, err := nfs.NewFs(context.Background(), "nfstest", "", config)
	require.Error(t, err)
	return err
}

// everyProgram answers every RPC program with the same reply.
func everyProgram(reply rpcReply) map[uint32]rpcReply {
	return map[uint32]rpcReply{nfsclient.MountProg: reply, nfsclient.Nfs3Prog: reply}
}

// TestNFSRefusedForUnprivilegedPort checks that a server which mounts the
// export but then refuses the NFS calls themselves, as an export with the
// default "secure" option does, still names both ways out.
func TestNFSRefusedForUnprivilegedPort(t *testing.T) {
	err := newFsOnFakeServer(t, map[uint32]rpcReply{
		nfsclient.MountProg: mountOKReply(),
		nfsclient.Nfs3Prog:  nfsStatusReply(13 /* NFS3ERR_ACCES */),
	}, nil)
	assert.Contains(t, err.Error(), "insecure")
	assert.Contains(t, err.Error(), "root")
}

// TestMountRefusedForUnprivilegedPort checks the error names both ways out of
// an export carrying the default "secure" option.
func TestMountRefusedForUnprivilegedPort(t *testing.T) {
	err := newFsOnFakeServer(t, everyProgram(mountStatusReply(13 /* MNT3ERR_ACCES */)), nil)
	assert.Contains(t, err.Error(), "insecure")
	assert.Contains(t, err.Error(), "root")
}

func TestMountExportNotFound(t *testing.T) {
	err := newFsOnFakeServer(t, everyProgram(mountStatusReply(2 /* MNT3ERR_NOENT */)), nil)
	assert.Contains(t, err.Error(), "export")
	assert.Contains(t, err.Error(), "/export")
}

// TestServerWithoutVersion3 checks the error says which protocol version this
// backend needs, which is what an NFSv4 only server reports.
func TestServerWithoutVersion3(t *testing.T) {
	err := newFsOnFakeServer(t, everyProgram(rpcReply{acceptStatus: 2 /* PROG_MISMATCH */}), nil)
	assert.Contains(t, err.Error(), "NFSv3")
}

func TestServerWithoutMountProgram(t *testing.T) {
	err := newFsOnFakeServer(t, everyProgram(rpcReply{acceptStatus: 1 /* PROG_UNAVAIL */}), nil)
	assert.Contains(t, err.Error(), "NFSv3")
}

// TestConnectionRefusedNamesAddress checks the error says where rclone tried
// to connect, so a wrong port or host is obvious.
func TestConnectionRefusedNamesAddress(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, listener.Close())

	_, err = nfs.NewFs(context.Background(), "nfstest", "", configmap.Simple{
		"host":       "127.0.0.1",
		"export":     "/",
		"mount_port": strconv.Itoa(port),
		"nfs_port":   strconv.Itoa(port),
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "127.0.0.1:"+strconv.Itoa(port))
}

// permissionFS refuses to read the directories named in denied.
type permissionFS struct {
	billy.Filesystem
	denied map[string]bool
}

func (p *permissionFS) ReadDir(name string) ([]os.FileInfo, error) {
	if p.denied[name] {
		return nil, os.ErrPermission
	}
	return p.Filesystem.ReadDir(name)
}

// TestListPermissionDenied checks that a directory rclone may not read reports
// the refusal, rather than looking like an empty directory.
func TestListPermissionDenied(t *testing.T) {
	bfs := memfs.New()
	require.NoError(t, bfs.MkdirAll("secret", 0o755))
	file, err := bfs.Create("secret/file.txt")
	require.NoError(t, err)
	require.NoError(t, file.Close())
	f := newTestFsOn(t, &permissionFS{Filesystem: bfs, denied: map[string]bool{"secret": true}}, "")

	entries, err := f.List(context.Background(), "secret")
	require.Error(t, err)
	assert.Empty(t, entries)
	assert.NotEqual(t, fs.ErrorDirNotFound, err)
	assert.Contains(t, err.Error(), "refused access")
}

// TestMountRefusedFromPrivilegedPort checks that a refusal is not blamed on
// the source port when that port was already privileged.
func TestMountRefusedFromPrivilegedPort(t *testing.T) {
	err := newFsOnFakeServer(t, everyProgram(mountStatusReply(13 /* MNT3ERR_ACCES */)),
		configmap.Simple{"privileged_port": "true"})
	if strings.Contains(err.Error(), "failed to connect") {
		t.Skip("this user may not bind a privileged source port")
	}
	assert.NotContains(t, err.Error(), "insecure")
	assert.Contains(t, err.Error(), "allows this client")
}

// TestPrecisionIsWholeSeconds checks the declared modification time precision.
//
// The precision actually stored is a property of the server's filesystem and
// cannot be discovered over the protocol, so the backend has to claim the
// coarsest precision a server may have.
func TestPrecisionIsWholeSeconds(t *testing.T) {
	f := newTestFs(t, "", nil)
	assert.Equal(t, time.Second, f.Precision())
}

// TestRepeatedSyncDoesNotRetransfer checks that syncing unchanged data twice
// transfers nothing the second time, which is what an overstated modification
// time precision would break.
func TestRepeatedSyncDoesNotRetransfer(t *testing.T) {
	f := newTestFs(t, "", map[string]string{
		"dir/one.txt": "hello world",
		"two.txt":     "more data",
	})
	ctx := context.Background()
	dst, err := local.NewFs(ctx, "local", t.TempDir(), configmap.Simple{})
	require.NoError(t, err)

	first := accounting.WithStatsGroup(ctx, "first-sync")
	require.NoError(t, rclonesync.CopyDir(first, dst, f, false))
	require.Equal(t, int64(2), accounting.Stats(first).GetTransfers(),
		"first sync should transfer both files")

	ctx = accounting.WithStatsGroup(ctx, "second-sync")
	require.NoError(t, rclonesync.CopyDir(ctx, dst, f, false))
	assert.Equal(t, int64(0), accounting.Stats(ctx).GetTransfers(),
		"second sync should transfer nothing")
}

// newTestFsWithLinks serves files plus the symlinks in links, which maps the
// name of each link to the target it points at.
func newTestFsWithLinks(t *testing.T, files, links map[string]string) fs.Fs {
	t.Helper()
	bfs := populate(t, files)
	for name, target := range links {
		require.NoError(t, bfs.Symlink(target, name))
	}
	return newTestFsOn(t, bfs, "")
}

// TestListSkipsSymlinkToFile checks that a link to a file is left out of the
// listing rather than offered as a file whose contents are the link target.
func TestListSkipsSymlinkToFile(t *testing.T) {
	f := newTestFsWithLinks(t,
		map[string]string{"target.txt": "hello"},
		map[string]string{"link.txt": "target.txt"})

	entries, err := f.List(context.Background(), "")
	require.NoError(t, err)
	assert.Equal(t, []string{"target.txt"}, names(entries))
}

// TestListSkipsSymlinkToDirectory checks that a link to a directory is left
// out, so a tree walk cannot descend into the same directory twice.
func TestListSkipsSymlinkToDirectory(t *testing.T) {
	f := newTestFsWithLinks(t,
		map[string]string{"dir/inner.txt": "data"},
		map[string]string{"dirlink": "dir"})

	entries, err := f.List(context.Background(), "")
	require.NoError(t, err)
	assert.Equal(t, []string{"dir/"}, names(entries))
}

// TestListSkipsDanglingSymlink checks that a link to a missing target does not
// fail the listing of the directory holding it.
func TestListSkipsDanglingSymlink(t *testing.T) {
	f := newTestFsWithLinks(t,
		map[string]string{"real.txt": "hello"},
		map[string]string{"dangling.txt": "nowhere.txt"})

	entries, err := f.List(context.Background(), "")
	require.NoError(t, err)
	assert.Equal(t, []string{"real.txt"}, names(entries))
}

// TestWalkWithSymlinkLoopTerminates checks that a link pointing at one of its
// own parents does not send a recursive walk round for ever.
func TestWalkWithSymlinkLoopTerminates(t *testing.T) {
	f := newTestFsWithLinks(t,
		map[string]string{"a/b/deep.txt": "data"},
		map[string]string{"a/b/loop": "/a"})

	var got []string
	err := walk.ListR(context.Background(), f, "", true, -1, walk.ListAll, func(entries fs.DirEntries) error {
		got = append(got, names(entries)...)
		return nil
	})
	require.NoError(t, err)
	sort.Strings(got)
	assert.Equal(t, []string{"a/", "a/b/", "a/b/deep.txt"}, got)
}

// TestNewObjectOnSymlink checks that a link is not reachable as an object
// either, so it is skipped however rclone arrives at it.
func TestNewObjectOnSymlink(t *testing.T) {
	f := newTestFsWithLinks(t,
		map[string]string{"target.txt": "hello"},
		map[string]string{"link.txt": "target.txt"})

	_, err := f.NewObject(context.Background(), "link.txt")
	assert.Equal(t, fs.ErrorObjectNotFound, err)
}

// TestOptionDefaultsAreMachineIndependent checks that no option default is
// taken from the machine rclone happens to be running on, which would make the
// generated documentation state a default nobody else sees.
func TestOptionDefaultsAreMachineIndependent(t *testing.T) {
	info, err := fs.Find("nfs")
	require.NoError(t, err)
	defaults := map[string]string{}
	for _, option := range info.Options {
		defaults[option.Name] = fmt.Sprint(option.Default)
	}

	assert.Equal(t, "-1", defaults["uid"])
	assert.Equal(t, "-1", defaults["gid"])
	assert.Equal(t, "unset", defaults["privileged_port"])
}

// TestNewFsOnFile checks that pointing a remote at a file reports the sentinel
// rclone relies on to run "cat remote:file" or "copy remote:file dst" against
// the containing directory.
func TestNewFsOnFile(t *testing.T) {
	f, err := tryNewTestFs(t, populate(t, map[string]string{
		"dir/file.txt":  "hello",
		"dir/other.txt": "world",
	}), "dir/file.txt")
	require.Equal(t, fs.ErrorIsFile, err)
	require.NotNil(t, f)

	assert.Equal(t, "dir", f.Root())
	entries, err := f.List(context.Background(), "")
	require.NoError(t, err)
	assert.Equal(t, []string{"file.txt", "other.txt"}, names(entries))
}

// TestNewFsOnFileAtExportRoot checks the same for a file directly in the
// export, where the containing directory is the root itself.
func TestNewFsOnFileAtExportRoot(t *testing.T) {
	f, err := tryNewTestFs(t, populate(t, map[string]string{"file.txt": "hello"}), "file.txt")
	require.Equal(t, fs.ErrorIsFile, err)
	assert.Equal(t, "", f.Root())
}

// TestNewFsOnMissingPath checks that a root which is not there yet is not
// mistaken for a file: rclone must be able to make an Fs for it.
func TestNewFsOnMissingPath(t *testing.T) {
	f, err := tryNewTestFs(t, populate(t, map[string]string{"file.txt": "hello"}), "missing")
	require.NoError(t, err)
	assert.Equal(t, "missing", f.Root())
}
