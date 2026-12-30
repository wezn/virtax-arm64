#ifndef VIRTAX_ABI_H
#define VIRTAX_ABI_H

#include <linux/ioctl.h>
#include <linux/types.h>

#define VIRTAX_NAME_SIZE 64
#define VIRTAX_NO_SUCH_MEMORY 5
#define VIRTAX_KIND 'x'
/*
 * The number of this ABI: the ioctls and their structs, here, in abi.zig and
 * in src/abi.rs, which must all say the same. Whoever changes any of them
 * makes it one more in all three. The module will not load when abi.zig
 * says another, and programs refuse a module whose number they do not know.
 */
#define VIRTAX_ABI 2

struct virtax_open {
	char layer[VIRTAX_NAME_SIZE];
	/* The layer's size, in bytes: a whole number of pages. */
	u64 size;
	u32 failure;
	u32 reserved;
};

struct virtax_runs {
	/* The address of the caller's array of `capacity` Pages. */
	u64 runs;
	/* How many Pages `runs` has room for (a count of entries). */
	u64 capacity;
	/* How many Pages the module wrote to `runs` (a count of entries). */
	u64 count;
};

/*
 * mode VIRTAX_TAKE_OPEN takes the memory open: write() may go on laying into
 * its regions until the taker seals it (VIRTAX_MEMORY_SEAL), which a vmm
 * does before it first runs the machine. Any other take is sealed at once.
 */
#define VIRTAX_TAKE_OPEN 1

struct virtax_take {
	char memory[VIRTAX_NAME_SIZE];
	/* The memory's size, in bytes, as the module answers it. */
	u64 size;
	u32 failure;
	u32 mode;
};

#define VIRTAX_MEMORY_TAKE _IOWR(VIRTAX_KIND, 1, struct virtax_take)
#define VIRTAX_MEMORY_SEAL _IO(VIRTAX_KIND, 3)

struct virtax_release {
	/* The first page to give back, as a page's index in the memory (in pages, not bytes). */
	u64 first;
	/* How many pages to give back (in pages, not bytes). */
	u64 count;
	/* How many pages were given back (in pages, not bytes). */
	u64 released;
};

#define VIRTAX_MEMORY_RELEASE _IOWR(VIRTAX_KIND, 2, struct virtax_release)

#define VIRTAX_STORAGE_OUTGOING _IOWR(VIRTAX_KIND, 1, struct virtax_open)
#define VIRTAX_STORAGE_INCOMING _IOWR(VIRTAX_KIND, 2, struct virtax_open)
#define VIRTAX_STORAGE_PAGES _IOWR(VIRTAX_KIND, 3, struct virtax_runs)
#define VIRTAX_STORAGE_FINISH _IO(VIRTAX_KIND, 4)

#endif
