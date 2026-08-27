---
title: "NFS"
description: "Rclone docs for the NFS backend"
versionIntroduced: "v1.76"
---

# NFS

NFS is [a protocol for sharing files over a network](https://en.wikipedia.org/wiki/Network_File_System),
found on most NAS appliances and Unix servers.

This backend speaks the protocol directly, so an export can be read without
mounting it and without root. It is not related to the
[`rclone serve nfs`](/commands/rclone_serve_nfs/) command, which goes the other
way and serves an rclone remote over NFS.

Paths are specified as `remote:path`, relative to the root of the export
chosen when the remote was configured. Subdirectories work as usual, e.g.
`remote:path/to/dir`.

Two limits decide whether this backend suits you at all: it speaks
[NFSv3 only](#nfsv3-only), and it is [read only](#read-only).

## Limitations

### NFSv3 only

Only version 3 of the protocol is supported. A server which offers NFSv4 only,
with NFSv3 disabled, cannot be used: NFSv4 dropped the separate MOUNT protocol
and no longer registers with the portmapper, so it needs a different
implementation. Such a server is reported as having no NFS version 3
registered with its portmapper.

Most NAS appliances and Linux servers offer both versions, in which case
nothing needs to be done. On Linux, `/etc/exports` controls this and NFSv3 is
usually enabled; `rpcinfo -p SERVER` lists the versions a server offers.

### Read only

This backend can only read. Commands which would modify the export - `copy` to
it, `sync` to it, `move`, `delete`, `mkdir`, `rmdir`, `touch` - fail with a
"remote is read only" error. Writing is not implemented yet.

So these commands work:

| Command | Notes |
|---------|-------|
| `ls`, `lsl`, `lsd`, `lsf`, `lsjson`, `tree` | Listing, with sizes and modification times |
| `cat`, and `copy`, `sync` or `move` **from** the remote | Reading contents, whole or partial |
| `mount`, `serve` | Read only: writes through them fail |
| `check`, `size` | `check` compares sizes only, see below |

`rclone about` is not supported: the backend asks the server for no usage
figures.

## Configuration

Here is an example of making an NFS configuration.

First run

```console
rclone config
```

This will guide you through an interactive setup process.

```text
No remotes found, make a new one?
n) New remote
s) Set configuration password
q) Quit config
n/s/q> n
name> remote

Option Storage.
Type of storage to configure.
Choose a number from below, or type in your own value.
XX / NFS (NFSv3, read only)
   \ (nfs)
Storage> nfs

Option host.
NFS server hostname or IP address.
Enter a value.
host> nas.example.com

Option export.
Path of the export on the server, e.g. "/srv/nfs".
Enter a string value. Press Enter for the default (/).
export> /srv/nfs

Edit advanced config?
y) Yes
n) No (default)
y/n> n

Configuration complete.
Options:
- type: nfs
- host: nas.example.com
- export: /srv/nfs
Keep this "remote" remote?
y) Yes this is OK (default)
e) Edit this remote
d) Delete this remote
y/e/d> y
```

Once configured you can list the export with

```console
rclone lsd remote:
```

and copy files off it with

```console
rclone copy remote:path/to/dir /tmp/dir
```

### Connecting through a firewall

By default rclone asks the server's portmapper, on port 111, which ports the
MOUNT and NFS services listen on. Set both `mount_port` and `nfs_port` when
port 111 is blocked by a firewall, or when the server runs no portmapper at
all. On Linux `rpcinfo -p SERVER` prints the ports to use, and pinning mountd
to a known port is what `/etc/nfs.conf` or `RPCMOUNTDOPTS` are usually for.

### Privileged source ports

An export carries the `secure` option unless it says `insecure`, and `secure`
means the server only accepts connections coming from a source port below
1024. Binding such a port requires root, so while `privileged_port` is unset
rclone uses one only when it runs as root.

If the server refuses access, either

- add `insecure` to the export on the server, so it accepts any source port, or
- run rclone as root, which takes a privileged port and satisfies `secure`.

The error rclone reports when it is refused names both. Setting
`privileged_port` explicitly is only for the unusual cases: false to stay off a
privileged port even as root, true to fail loudly rather than quietly connect
from an unprivileged one.

### Which user the server sees

Rclone identifies itself to the server with a uid and gid, which is how NFS
authenticates: the export decides what that user may read. The uid and gid of
the process are sent unless `uid` and `gid` are set, so rclone sees the same
files as that user would over a normal mount.

Set them when the files rclone needs belong to another user, e.g. `uid = 0` for
an export which only root may read - though most exports carry `root_squash`,
which maps root to `nobody` and makes that the least useful choice. There is no
password: an export which allows a client trusts the ids it sends.

### Modification times and hashes

Modification times are read from the server and are used to decide what needs
transferring. They are treated as accurate to the whole second: NFSv3 carries
nanoseconds, but what a server really stores depends on its filesystem and the
protocol offers no way to ask, so rclone claims the coarsest precision any
server may have. Overstating it would make every sync transfer files which
never changed.

NFS has no checksums, so no hashes are supported. This means `rclone check`
falls back to comparing sizes only, unless it is given `--download` to compare
contents, and `sync` decides what to copy from size and modification time
rather than from a hash.

### Symbolic links

Symlinks are skipped, with a warning, as the local backend does by default.
Reading one as a file would copy the path it points at rather than the file it
names, and following one would need the loop and dangling target handling that
`-L/--copy-links` brings with it. Special files such as sockets and devices are
skipped for the same reason. Set `skip_links` to silence the warnings.

<!-- autogenerated options start - DO NOT EDIT - instead edit fs.RegInfo in backend/nfs/nfs.go and run make backenddocs to verify --> <!-- markdownlint-disable-line line-length -->
### Standard options

Here are the Standard options specific to nfs (NFS (NFSv3, read only)).

#### --nfs-host

NFS server hostname or IP address.

Properties:

- Config:      host
- Env Var:     RCLONE_NFS_HOST
- Type:        string
- Required:    true

#### --nfs-export

Path of the export on the server, e.g. "/srv/nfs".

Properties:

- Config:      export
- Env Var:     RCLONE_NFS_EXPORT
- Type:        string
- Default:     "/"

### Advanced options

Here are the Advanced options specific to nfs (NFS (NFSv3, read only)).

#### --nfs-uid

UID sent as the AUTH_UNIX credential.

Leave at -1 to send the uid of the current process.

Properties:

- Config:      uid
- Env Var:     RCLONE_NFS_UID
- Type:        int
- Default:     -1

#### --nfs-gid

GID sent as the AUTH_UNIX credential.

Leave at -1 to send the gid of the current process.

Properties:

- Config:      gid
- Env Var:     RCLONE_NFS_GID
- Type:        int
- Default:     -1

#### --nfs-mount-port

Port of the MOUNT service.

Leave at 0 to discover it through the portmapper on port 111. Set this when
the portmapper is unavailable or blocked by a firewall.

Properties:

- Config:      mount_port
- Env Var:     RCLONE_NFS_MOUNT_PORT
- Type:        int
- Default:     0

#### --nfs-nfs-port

Port of the NFS service.

Leave at 0 to discover it through the portmapper on port 111. Set this when
the portmapper is unavailable or blocked by a firewall.

Properties:

- Config:      nfs_port
- Env Var:     RCLONE_NFS_NFS_PORT
- Type:        int
- Default:     0

#### --nfs-privileged-port

Connect from a privileged source port (below 1024).

Exports carrying the default "secure" option reject connections from
unprivileged ports, but binding a privileged port requires root. Leave unset to
connect from a privileged port only when running as root.

Properties:

- Config:      privileged_port
- Env Var:     RCLONE_NFS_PRIVILEGED_PORT
- Type:        Tristate
- Default:     unset

#### --nfs-skip-links

Don't warn about skipped symlinks and special files.

Symlinks and special files such as sockets and devices are always skipped
because they have no contents to copy. This flag silences the warning which
says so, as you explicitly acknowledge that they should be skipped.

Properties:

- Config:      skip_links
- Env Var:     RCLONE_NFS_SKIP_LINKS
- Type:        bool
- Default:     false

#### --nfs-encoding

The encoding for the backend.

See the [encoding section in the overview](/overview/#encoding) for more info.

Properties:

- Config:      encoding
- Env Var:     RCLONE_NFS_ENCODING
- Type:        Encoding
- Default:     Slash,Del,Ctl,Dot

#### --nfs-description

Description of the remote.

Properties:

- Config:      description
- Env Var:     RCLONE_NFS_DESCRIPTION
- Type:        string
- Required:    false

<!-- autogenerated options stop -->
