/*
 * libhtshim: an LD_PRELOAD shim that journals what a process has made
 * durable, so that a test can replay the journal after a SIGKILL and revert
 * every file to what a disk that honours fsync would hold after a power cut.
 * kill -9 keeps the page cache, so it cannot lose unsynced bytes by itself.
 *
 * Build: cc -shared -fPIC -O2 -Wall -Wextra -pthread -o libhtshim.so shim.c -ldl
 * Target: Linux, 64-bit glibc, dynamically linked programs. Rust's std calls
 * open64, openat64, fsync, fdatasync, ftruncate64, rename and unlink.
 *
 * Environment, read once when the library loads:
 *   HTSHIM_JOURNAL=<path>  the journal; unset for none.
 *   HTSHIM_CRASH_AT=<n>    SIGKILL the process at its n-th crash point
 *                          (1-based); unset or 0 for never.
 *   HTSHIM_CRASH_CLASS=all|meta
 *                          which calls are crash points: all counts every
 *                          call listed below; meta counts all but fdatasync.
 *   HTSHIM_OFF=<path>      the power switch: once a file is there, no sync,
 *                          truncation, rename or removal happens any more;
 *                          the thread that asks for one waits to be killed.
 *                          Processes that are killed one after another, each
 *                          with its switch turned at one moment, have lost
 *                          their power at that moment.
 *   HTSHIM_LIE=<text>      a disk that lies: a sync of a file whose path has
 *                          the text in it answers 0 and is not journaled.
 *
 * Counted calls: fsync, fdatasync, ftruncate, ftruncate64, rename, renameat,
 * unlink and unlinkat (an unlinkat with AT_REMOVEDIR removes a directory,
 * not a file, and passes through uncounted). Each has two crash points, one
 * before the real call and one after it has returned, before its journal
 * record is written. Opens are not crash points.
 *
 * A journal record is 32 bytes, little-endian, one write(2) on an O_APPEND
 * descriptor so that it lands whole: kind u8, seven zero bytes, then dev,
 * ino and len as u64 (dev and ino as stat(2) gives them).
 *   'S'  fsync or fdatasync of a regular file returned 0: its first len bytes
 *        are durable. len is the size before the call, so bytes appended
 *        while the call ran are not claimed.
 *   'T'  a regular file now has length len: after ftruncate, or after an
 *        open with O_TRUNC (len 0, whether or not the open created it).
 *   'U'  the inode is gone: unlink of its last name, or rename over its
 *        last name.
 * Calls that fail journal nothing. A journal write that fails is ignored: it
 * must never fail the program that is being tested.
 *
 * Not modelled: only the bytes of a file are, not the namespace (a create,
 * rename or unlink counts as durable at once); hard links are ignored.
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

/* A 64-bit target: off_t and off64_t are one type. Fails to compile otherwise. */
typedef char shim_needs_64_bit_off_t[sizeof(off_t) == 8 ? 1 : -1];

/* The lowest descriptor the journal may take, to stay out of the program's way. */
#define JOURNAL_FD_MIN 1000

typedef int (*open_fn)(const char *, int, ...);
typedef int (*openat_fn)(int, const char *, int, ...);

static open_fn real_open, real_open64;
static openat_fn real_openat, real_openat64;
static int (*real_fsync)(int);
static int (*real_fdatasync)(int);
static int (*real_ftruncate)(int, off_t);
static int (*real_ftruncate64)(int, off_t);
static int (*real_rename)(const char *, const char *);
static int (*real_renameat)(int, const char *, int, const char *);
static int (*real_unlink)(const char *);
static int (*real_unlinkat)(int, const char *, int);

/* The journal descriptor, or -1; fixed once init has run. */
static int journal_fd = -1;

/* The power switch's path, and the text of the paths whose syncs are lies;
 * empty for none. */
static char off_path[512];
static char lie_text[128];
/* The crash point to die at, 0 for never, and whether fdatasync counts. */
static unsigned long long crash_at;
static int count_fdatasync = 1;
/* Crash points passed so far, by every thread. */
static unsigned long long points;

/* 0 before init, 1 while it runs, 2 after. */
static int init_state;

/* Puts the journal in the order things happened where the order matters: a
 * file's inode number is free for reuse once its last name is gone, so the
 * record of that removal must reach the journal before any record of the new
 * file that takes the number, which another thread may write at once. A
 * removal, a rename over a file and a truncation hold this lock from the real
 * call to the end of their record, and every other record is written under
 * it. Syncs hold it only for the record, never for the sync itself. */
static pthread_mutex_t order = PTHREAD_MUTEX_INITIALIZER;

/* Sets *slot to the next definition of name, or stops the process: a shim that
 * cannot call through would fail every call of the program under test. */
static void resolve(void *slot, const char *name) {
    void *fn = dlsym(RTLD_NEXT, name);
    if (fn == NULL) {
        static const char msg[] = "libhtshim: cannot resolve a libc function\n";
        if (write(2, msg, sizeof msg - 1) < 0) {
            /* nothing left to tell */
        }
        _exit(70);
    }
    memcpy(slot, &fn, sizeof fn);
}

/* A decimal number, up to the first character that is not a digit. strtoull is
 * not used: a compiler for a newer glibc gives it a name (__isoc23_strtoull)
 * that the glibc of a container's older system does not have. */
static unsigned long long number(const char *text) {
    unsigned long long n = 0;
    for (; *text >= '0' && *text <= '9'; text++) {
        n = 10 * n + (unsigned long long)(*text - '0');
    }
    return n;
}

/* A copy of an environment variable, empty if it is not set or too long. */
static void setting(const char *name, char *to, size_t size) {
    const char *value = getenv(name);
    if (value != NULL && strlen(value) < size) {
        memcpy(to, value, strlen(value) + 1);
    }
}

static void init(void) {
    int expected = 0;
    if (!__atomic_compare_exchange_n(&init_state, &expected, 1, 0, __ATOMIC_ACQ_REL,
                                     __ATOMIC_ACQUIRE)) {
        /* Another thread is on it: wait for the pointers. */
        while (__atomic_load_n(&init_state, __ATOMIC_ACQUIRE) != 2) {
            sched_yield();
        }
        return;
    }
    int saved = errno;
    resolve(&real_open, "open");
    resolve(&real_open64, "open64");
    resolve(&real_openat, "openat");
    resolve(&real_openat64, "openat64");
    resolve(&real_fsync, "fsync");
    resolve(&real_fdatasync, "fdatasync");
    resolve(&real_ftruncate, "ftruncate");
    resolve(&real_ftruncate64, "ftruncate64");
    resolve(&real_rename, "rename");
    resolve(&real_renameat, "renameat");
    resolve(&real_unlink, "unlink");
    resolve(&real_unlinkat, "unlinkat");

    const char *at = getenv("HTSHIM_CRASH_AT");
    if (at != NULL && *at != '\0') {
        crash_at = number(at);
    }
    const char *class = getenv("HTSHIM_CRASH_CLASS");
    if (class != NULL && strcmp(class, "meta") == 0) {
        count_fdatasync = 0;
    }
    setting("HTSHIM_OFF", off_path, sizeof off_path);
    setting("HTSHIM_LIE", lie_text, sizeof lie_text);
    const char *journal = getenv("HTSHIM_JOURNAL");
    if (journal != NULL && *journal != '\0') {
        int fd = real_open64(journal, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
        if (fd >= 0) {
            int high = fcntl(fd, F_DUPFD_CLOEXEC, JOURNAL_FD_MIN);
            if (high >= 0) {
                close(fd);
                fd = high;
            }
            journal_fd = fd;
        }
    }
    errno = saved;
    __atomic_store_n(&init_state, 2, __ATOMIC_RELEASE);
}

__attribute__((constructor)) static void ctor(void) {
    init();
}

/* A program may call in before the constructor has run, from the constructor
 * of another preloaded library. */
static inline void ensure(void) {
    if (__builtin_expect(__atomic_load_n(&init_state, __ATOMIC_ACQUIRE) != 2, 0)) {
        init();
    }
}

__attribute__((noreturn)) static void die(void) {
    kill(getpid(), SIGKILL);
    for (;;) {
        pause();
    }
}

/* Waits to be killed if the power is off. Never called with the lock held. */
static inline void powered(void) {
    if (off_path[0] == '\0') {
        return;
    }
    int saved = errno;
    if (access(off_path, F_OK) == 0) {
        for (;;) {
            pause();
        }
    }
    errno = saved;
}

/* Whether a sync of the file is a lie. */
static int lies(int fd) {
    if (lie_text[0] == '\0') {
        return 0;
    }
    int saved = errno;
    char link[64], path[1024];
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    ssize_t len = readlink(link, path, sizeof path - 1);
    errno = saved;
    if (len < 0) {
        return 0;
    }
    path[len] = '\0';
    return strstr(path, lie_text) != NULL;
}

/* One crash point; fdatasync_only marks the points that the meta class skips. */
static inline void crash_point(int fdatasync_only) {
    if (crash_at == 0 || (fdatasync_only && !count_fdatasync)) {
        return;
    }
    if (__atomic_add_fetch(&points, 1, __ATOMIC_RELAXED) == crash_at) {
        die();
    }
}

static void put_u64(unsigned char *at, uint64_t v) {
    for (int i = 0; i < 8; i++) {
        at[i] = (unsigned char)(v >> (8 * i));
    }
}

/* Appends one record. Errors are ignored on purpose. */
static void journal(char kind, const struct stat *st, uint64_t len) {
    if (journal_fd < 0) {
        return;
    }
    unsigned char rec[32];
    memset(rec, 0, sizeof rec);
    rec[0] = (unsigned char)kind;
    put_u64(rec + 8, (uint64_t)st->st_dev);
    put_u64(rec + 16, (uint64_t)st->st_ino);
    put_u64(rec + 24, len);
    if (write(journal_fd, rec, sizeof rec) < 0) {
        /* the program under test must not see it */
    }
}

/* The errno a wrapper returns with: the real call's if it failed, else the
 * caller's own from before, which our stat calls must not disturb. */
static inline int keep_errno(int rc, int before) {
    return rc < 0 ? errno : before;
}

static int sync_with(int fd, int (*real)(int), int fdatasync_only) {
    int before = errno;
    struct stat st;
    int regular = 0;
    powered();
    if (lies(fd)) {
        return 0;
    }
    crash_point(fdatasync_only);
    if (journal_fd >= 0 && fstat(fd, &st) == 0 && S_ISREG(st.st_mode)) {
        regular = 1;
    }
    int rc = real(fd);
    int e = keep_errno(rc, before);
    powered();
    crash_point(fdatasync_only);
    if (rc == 0 && regular) {
        /* The size before the call is what was written for sure. If another
         * thread cut the file meanwhile, claim no more than what is left. */
        uint64_t len = (uint64_t)st.st_size;
        pthread_mutex_lock(&order);
        struct stat now;
        if (fstat(fd, &now) == 0 && (uint64_t)now.st_size < len) {
            len = (uint64_t)now.st_size;
        }
        journal('S', &st, len);
        pthread_mutex_unlock(&order);
    }
    errno = e;
    return rc;
}

int fsync(int fd) {
    ensure();
    return sync_with(fd, real_fsync, 0);
}

int fdatasync(int fd) {
    ensure();
    return sync_with(fd, real_fdatasync, 1);
}

static int truncate_with(int fd, off_t len, int (*real)(int, off_t)) {
    int before = errno;
    powered();
    crash_point(0);
    pthread_mutex_lock(&order);
    int rc = real(fd, len);
    int e = keep_errno(rc, before);
    crash_point(0);
    if (rc == 0 && journal_fd >= 0) {
        struct stat st;
        if (fstat(fd, &st) == 0 && S_ISREG(st.st_mode)) {
            journal('T', &st, (uint64_t)len);
        }
    }
    pthread_mutex_unlock(&order);
    errno = e;
    return rc;
}

int ftruncate(int fd, off_t len) {
    ensure();
    return truncate_with(fd, len, real_ftruncate);
}

int ftruncate64(int fd, off_t len) {
    ensure();
    return truncate_with(fd, len, real_ftruncate64);
}

/* Whether st is a regular file with one name: the only kind whose bytes are
 * lost with its last name. */
static inline int sole_regular(const struct stat *st) {
    return S_ISREG(st->st_mode) && st->st_nlink == 1;
}

static int unlink_with(int dirfd, const char *path, int flags, int at_variant) {
    int before = errno;
    struct stat st;
    int sole = 0;
    powered();
    crash_point(0);
    if (journal_fd >= 0) {
        int ok = at_variant ? fstatat(dirfd, path, &st, AT_SYMLINK_NOFOLLOW) == 0
                            : lstat(path, &st) == 0;
        sole = ok && sole_regular(&st);
    }
    pthread_mutex_lock(&order);
    int rc = at_variant ? real_unlinkat(dirfd, path, flags) : real_unlink(path);
    int e = keep_errno(rc, before);
    crash_point(0);
    if (rc == 0 && sole) {
        journal('U', &st, 0);
    }
    pthread_mutex_unlock(&order);
    errno = e;
    return rc;
}

int unlink(const char *path) {
    ensure();
    return unlink_with(AT_FDCWD, path, 0, 0);
}

int unlinkat(int dirfd, const char *path, int flags) {
    ensure();
    if (flags & AT_REMOVEDIR) {
        return real_unlinkat(dirfd, path, flags);
    }
    return unlink_with(dirfd, path, flags, 1);
}

static int rename_with(int olddirfd, const char *old, int newdirfd, const char *new_,
                       int at_variant) {
    int before = errno;
    struct stat replaced;
    int sole = 0;
    powered();
    crash_point(0);
    if (journal_fd >= 0 && fstatat(newdirfd, new_, &replaced, AT_SYMLINK_NOFOLLOW) == 0 &&
        sole_regular(&replaced)) {
        /* Only a file that the rename really replaces: not the same inode
         * under two names, which rename leaves alone. */
        struct stat moved;
        sole = !(fstatat(olddirfd, old, &moved, AT_SYMLINK_NOFOLLOW) == 0 &&
                 moved.st_dev == replaced.st_dev && moved.st_ino == replaced.st_ino);
    }
    pthread_mutex_lock(&order);
    int rc = at_variant ? real_renameat(olddirfd, old, newdirfd, new_) : real_rename(old, new_);
    int e = keep_errno(rc, before);
    crash_point(0);
    if (rc == 0 && sole) {
        journal('U', &replaced, 0);
    }
    pthread_mutex_unlock(&order);
    errno = e;
    return rc;
}

int rename(const char *old, const char *new_) {
    ensure();
    return rename_with(AT_FDCWD, old, AT_FDCWD, new_, 0);
}

int renameat(int olddirfd, const char *old, int newdirfd, const char *new_) {
    ensure();
    return rename_with(olddirfd, old, newdirfd, new_, 1);
}

/* Whether open flags take a mode argument. */
static inline int takes_mode(int flags) {
    return (flags & O_CREAT) != 0 || (flags & O_TMPFILE) == O_TMPFILE;
}

/* After an open: an O_TRUNC that succeeded on a regular file left it empty. */
static int opened(int fd, int flags, int before) {
    int e = keep_errno(fd, before);
    if (fd >= 0 && (flags & O_TRUNC) != 0 && journal_fd >= 0) {
        struct stat st;
        if (fstat(fd, &st) == 0 && S_ISREG(st.st_mode)) {
            pthread_mutex_lock(&order);
            journal('T', &st, 0);
            pthread_mutex_unlock(&order);
        }
    }
    errno = e;
    return fd;
}

#define OPEN_MODE(flags, mode)                \
    mode_t mode = 0;                          \
    if (takes_mode(flags)) {                  \
        va_list ap;                           \
        va_start(ap, flags);                  \
        mode = va_arg(ap, mode_t);            \
        va_end(ap);                           \
    }                                         \
    if ((flags & O_TRUNC) != 0) {             \
        powered();                            \
    }

int open(const char *path, int flags, ...) {
    ensure();
    int before = errno;
    OPEN_MODE(flags, mode)
    return opened(real_open(path, flags, mode), flags, before);
}

int open64(const char *path, int flags, ...) {
    ensure();
    int before = errno;
    OPEN_MODE(flags, mode)
    return opened(real_open64(path, flags, mode), flags, before);
}

int openat(int dirfd, const char *path, int flags, ...) {
    ensure();
    int before = errno;
    OPEN_MODE(flags, mode)
    return opened(real_openat(dirfd, path, flags, mode), flags, before);
}

int openat64(int dirfd, const char *path, int flags, ...) {
    ensure();
    int before = errno;
    OPEN_MODE(flags, mode)
    return opened(real_openat64(dirfd, path, flags, mode), flags, before);
}
