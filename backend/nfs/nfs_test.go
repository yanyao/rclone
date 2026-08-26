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
	"context"
	"net"
	"os"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	billy "github.com/go-git/go-billy/v5"
	nfsserver "github.com/willscott/go-nfs"
	nfshelper "github.com/willscott/go-nfs/helpers"
	"github.com/willscott/go-nfs/helpers/memfs"

	"github.com/rclone/rclone/backend/nfs"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/hash"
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

	host, port := startTestServer(t, bfs)
	f, err := nfs.NewFs(context.Background(), "nfstest", root, configmap.Simple{
		"host":       host,
		"export":     "/",
		"mount_port": strconv.Itoa(port),
		"nfs_port":   strconv.Itoa(port),
	})
	require.NoError(t, err)
	return f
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

	host, port := startTestServer(t, counting)
	f, err := nfs.NewFs(context.Background(), "nfstest", "", configmap.Simple{
		"host":       host,
		"export":     "/",
		"mount_port": strconv.Itoa(port),
		"nfs_port":   strconv.Itoa(port),
	})
	require.NoError(t, err)

	before := counting.count()
	entries, err := f.List(context.Background(), "")
	require.NoError(t, err)
	require.Len(t, entries, 5)

	assert.Equal(t, 1, counting.count()-before,
		"listing a directory of 5 files should read it once")
}
