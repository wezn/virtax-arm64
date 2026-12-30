#include <linux/fadvise.h>
#include <linux/fs.h>
#include <linux/bvec.h>
#include <linux/highmem.h>
#include <linux/magic.h>
#include <linux/pagemap.h>
#include <linux/slab.h>
#include <linux/uio.h>

#include "virtax.h"

struct file *virtax_file_open(const char *path, bool write, u64 *size)
{
	struct file *file = filp_open(path, write ? O_RDWR | O_CREAT | O_LARGEFILE : O_RDONLY | O_LARGEFILE, 0600);

	if (IS_ERR(file))
		return NULL;
	*size = i_size_read(file_inode(file));
	return file;
}

void virtax_file_close(struct file *file)
{
	filp_close(file, NULL);
}

int virtax_file_page(struct file *file, u64 index, struct page *page)
{
	loff_t position = (loff_t)index << PAGE_SHIFT;
	loff_t data = vfs_llseek(file, position, SEEK_DATA);
	void *address;
	ssize_t read;

	if (data == -ENXIO || (data >= 0 && data >= position + PAGE_SIZE))
		return 0;
	address = kmap_local_page(page);
	read = kernel_read(file, address, PAGE_SIZE, &position);
	if (read >= 0 && read < PAGE_SIZE)
		memset(address + read, 0, PAGE_SIZE - read);
	kunmap_local(address);
	return read < 0 ? read : 1;
}

/*
 * The next run of data of `file` from page `from` on: 1 with it in
 * `*data` and `*hole` (its first page past it); 0 when the file has no data
 * from there on (-ENXIO, the end); or the error of a look that failed, which
 * is never taken for the end: a run left out of a layer's runs would leave
 * its pages out of what is read of it.
 */
int virtax_file_data(struct file *file, u64 from, u64 *data, u64 *hole)
{
	loff_t start;
	loff_t end;

	if (virtax_fail_look())
		return -EIO;
	start = vfs_llseek(file, (loff_t)from << PAGE_SHIFT, SEEK_DATA);
	if (start == -ENXIO)
		return 0;
	if (start < 0)
		return start;
	end = vfs_llseek(file, start, SEEK_HOLE);
	if (end < 0)
		return end;
	*data = start >> PAGE_SHIFT;
	*hole = (end + PAGE_SIZE - 1) >> PAGE_SHIFT;
	return 1;
}

struct file *virtax_file_open_away(const char *path, u64 *size)
{
	struct file *file = filp_open(path, O_RDWR | O_LARGEFILE, 0);

	if (IS_ERR(file))
		return NULL;
	vfs_fadvise(file, 0, 0, POSIX_FADV_RANDOM);
	filemap_write_and_wait(file->f_mapping);
	/*
	 * The file's own cursor of its mapping's write-back errors starts past
	 * any that came before this open: a batch learns only of failures of
	 * write-backs begun from here on (virtax_file_written_back).
	 */
	file_check_and_advance_wb_err(file);
#if VIRTAX_CAN_ORDER_FOLIOS
	mapping_set_folio_order_range(file->f_mapping, 0, 0);
#endif
	invalidate_mapping_pages(file->f_mapping, 0, -1);
	/* The size of what the file's data is: the device's, for a node of one. */
	*size = i_size_read(file->f_mapping->host);
	return file;
}

/*
 * Whether the file keeps its pages in memory: on tmpfs (shmem) or ramfs, a
 * page written to the file is the file's data itself, which no invalidation
 * takes out of the page cache, so nothing put away into it ever leaves
 * memory and the bound on the file's cached pages (virtax_file_cached) is
 * reached for good. On hugetlbfs, whose files are memory too, a file takes
 * no write at all: every batch put away into it would fail and its pages
 * stay in memory. Asked of the file's own inode and of the one its data is
 * on: an overlayfs file's data is on its upper file system's file, here
 * copied up by the open for writing.
 *
 * Only what a superblock says is told: a file system on a block device that
 * is itself memory (a loop device over a file on tmpfs, a brd ram disk,
 * zram) says nothing of it, and is not refused.
 */
static bool virtax_in_memory(const struct inode *inode)
{
	unsigned long kind = inode->i_sb->s_magic;

	return kind == TMPFS_MAGIC || kind == RAMFS_MAGIC || kind == HUGETLBFS_MAGIC;
}

bool virtax_file_in_memory(struct file *file)
{
	return virtax_in_memory(file_inode(file)) || virtax_in_memory(d_real_inode(file->f_path.dentry));
}

/*
 * A direct read first writes back and waits for the file's dirty pages in
 * its range, and then answers with the mapping's error flags, whatever range
 * they came from, clearing them (filemap_write_and_wait_range): a batch's
 * failed write-back would fail a read whose own bytes are sound. Such an
 * answer is not the read's own, and the read is asked again: the flags are
 * cleared by then. The batch learns of its failure from the writing file's
 * own cursor all the same. A read of the disk that fails fails each time.
 */
#define VIRTAX_DIRECT_TRIES 3

static bool virtax_file_asked_again(struct file *file, int error, int tries)
{
	return (file->f_flags & O_DIRECT) && (error == -EIO || error == -ENOSPC) && tries < VIRTAX_DIRECT_TRIES;
}

static int virtax_file_page_io(struct file *file, u64 index, struct page *page, bool write)
{
	struct bio_vec vector;
	struct iov_iter iterator;
	loff_t position;
	ssize_t done;
	int tries = 0;

	do {
		position = (loff_t)index << PAGE_SHIFT;
		bvec_set_page(&vector, page, PAGE_SIZE, 0);
		iov_iter_bvec(&iterator, write ? ITER_SOURCE : ITER_DEST, &vector, 1, PAGE_SIZE);
		done = write ? vfs_iter_write(file, &iterator, &position, 0) : vfs_iter_read(file, &iterator, &position, 0);
		tries++;
	} while (!write && done < 0 && virtax_file_asked_again(file, done, tries));
	if (done < 0)
		return done;
	return done == PAGE_SIZE ? 0 : -EIO;
}

int virtax_file_write_at(struct file *file, u64 index, struct page *page)
{
	return virtax_file_page_io(file, index, page, true);
}

int virtax_file_read_at(struct file *file, u64 index, struct page *page)
{
	int error = virtax_file_page_io(file, index, page, false);

	invalidate_mapping_pages(file->f_mapping, index, index);
	return error;
}

/*
 * A run's vectors take 16 bytes a page, 1 KiB for a run of 64: too much for
 * a stack a fault may reach deep in a system call's own. They are allocated
 * for each run, and the run goes to or from the file in one call, as one
 * I/O; only when that allocation fails do they go on the stack, this many
 * pages a call, one call after the other.
 */
#define VIRTAX_RUN_VECTORS 32

static int virtax_file_run_part(struct file *file, loff_t *position, struct bio_vec *vectors,
				struct page **pages, u32 count, bool write)
{
	size_t bytes = (size_t)count << PAGE_SHIFT;
	struct iov_iter iterator;
	ssize_t done;
	u32 at;

	loff_t from = *position;
	int tries = 0;

	do {
		*position = from;
		for (at = 0; at < count; at++)
			bvec_set_page(&vectors[at], pages[at], PAGE_SIZE, 0);
		iov_iter_bvec(&iterator, write ? ITER_SOURCE : ITER_DEST, vectors, count, bytes);
		if (write)
			done = vfs_iter_write(file, &iterator, position, 0);
		else
			done = vfs_iter_read(file, &iterator, position, 0);
		tries++;
	} while (!write && done < 0 && virtax_file_asked_again(file, done, tries));
	if (done < 0)
		return done;
	return done == (ssize_t)bytes ? 0 : -EIO;
}

static int virtax_file_run_io(struct file *file, u64 first, struct page **pages, u32 count, bool write)
{
	struct bio_vec few[VIRTAX_RUN_VECTORS];
	struct bio_vec *vectors;
	loff_t position = (loff_t)first << PAGE_SHIFT;
	u32 moved;
	int error;

	if (count == 0 || count > VIRTAX_RUN_PAGES)
		return -EINVAL;
	vectors = kmalloc_array(count, sizeof(*vectors), GFP_KERNEL | __GFP_NOWARN);
	if (vectors) {
		error = virtax_file_run_part(file, &position, vectors, pages, count, write);
		kfree(vectors);
		return error;
	}
	for (moved = 0; moved < count; moved += VIRTAX_RUN_VECTORS) {
		error = virtax_file_run_part(file, &position, few, pages + moved,
					     min_t(u32, count - moved, VIRTAX_RUN_VECTORS), write);
		if (error)
			return error;
	}
	return 0;
}

int virtax_file_write_run(struct file *file, u64 first, struct page **pages, u32 count)
{
	return virtax_file_run_io(file, first, pages, count, true);
}

int virtax_file_read_run(struct file *file, u64 first, struct page **pages, u32 count)
{
	return virtax_file_run_io(file, first, pages, count, false);
}

int virtax_file_start(struct file *file, u64 first, u64 last)
{
	return filemap_fdatawrite_range(file->f_mapping, (loff_t)first << PAGE_SHIFT,
					((loff_t)(last + 1) << PAGE_SHIFT) - 1);
}

/*
 * Waits for the run's write-back, leaving the mapping's error flags as they
 * are: whether it failed is the writing file's to say, once every run of the
 * batch is waited for (virtax_file_written_back). The written pages then
 * leave the host's cache where they can: one the file system cannot let go
 * of yet stays, counted in the cache's bound (virtax_file_cached), and is
 * tidied later (virtax_file_tidy).
 */
void virtax_file_finish(struct file *file, u64 first, u64 last)
{
	struct address_space *mapping = file->f_mapping;

	filemap_fdatawait_range_keep_errors(mapping, (loff_t)first << PAGE_SHIFT,
					    ((loff_t)(last + 1) << PAGE_SHIFT) - 1);
	invalidate_inode_pages2_range(mapping, first, last);
}

/*
 * The first write-back error of the file's mapping since the last asked,
 * from the writing file's own cursor, which nothing else that opens the file
 * moves: a direct read clears the mapping's flags (above), never this. Each
 * failure is told once, to the first batch that asks after it.
 */
int virtax_file_written_back(struct file *file)
{
	return file_check_and_advance_wb_err(file);
}

u64 virtax_file_cached(struct file *file)
{
	return file->f_mapping->nrpages;
}

void virtax_file_tidy(struct file *file, u64 listed)
{
	if (file->f_mapping->nrpages > listed)
		invalidate_mapping_pages(file->f_mapping, 0, -1);
}

struct file *virtax_file_open_direct(const char *path)
{
	struct file *file = filp_open(path, O_RDONLY | O_LARGEFILE | O_DIRECT, 0);

	return IS_ERR(file) ? NULL : file;
}
