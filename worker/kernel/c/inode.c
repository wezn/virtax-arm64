#include <linux/anon_inodes.h>
#include <linux/fs_context.h>
#include <linux/mount.h>
#include <linux/pseudo_fs.h>

#include <linux/mm.h>
#include <linux/pagemap.h>
#include <linux/slab.h>

#include "virtax.h"

#define VIRTAX_MAGIC 0x76697274

static struct vfsmount *virtax_mount;

void *virtax_inode_new(void)
{
	struct inode *inode = alloc_anon_inode(virtax_mount->mnt_sb);

	return IS_ERR(inode) ? NULL : inode;
}

void virtax_inode_free(struct inode *inode)
{
	iput(inode);
}

#ifdef VIRTAX_TEST_HOOKS
/* For the module's tests: how many times a region's pages were taken out of sight. */
static ulong zaps;
module_param(zaps, ulong, 0400);
MODULE_PARM_DESC(zaps, "for tests: how many times pages of a region were taken out of its mappings");
#endif

void virtax_zap(struct inode *inode, u64 first, u64 count)
{
#ifdef VIRTAX_TEST_HOOKS
	atomic_long_inc((atomic_long_t *)&zaps);
#endif
	unmap_mapping_range(inode->i_mapping, (loff_t)first << PAGE_SHIFT, (loff_t)count << PAGE_SHIFT, 1);
}

/* Pages one call of clean_record_shared_mapping_range covers: its bitmap's bits. */
#define VIRTAX_CLEANED_AT_ONCE (PAGE_SIZE * BITS_PER_BYTE)

/*
 * Write-protects the pages and clears their PTEs' dirty bits, so that the
 * next write to any of them faults through page_mkwrite and is marked: a PTE
 * left read only but dirty is made writable again without page_mkwrite, by an
 * mprotect back to writable or a NUMA hinting fault, since the VMA has
 * page_mkwrite (can_change_shared_pte_writable). Without memory for the
 * bitmap that cleaning records into, it says so (false) once they are write
 * protected, and the caller unmaps them, under their buckets.
 */
bool virtax_protect(struct inode *inode, u64 first, u64 count)
{
	struct address_space *mapping = inode->i_mapping;
	unsigned long *bitmap;
	u64 done;

	wp_shared_mapping_range(mapping, first, count);
	bitmap = kmalloc(PAGE_SIZE, GFP_KERNEL);
	if (!bitmap)
		return false;
	for (done = 0; done < count; done += VIRTAX_CLEANED_AT_ONCE) {
		pgoff_t at = first + done, start = 0, end = 0;
		pgoff_t pages = min_t(u64, count - done, VIRTAX_CLEANED_AT_ONCE);

		clean_record_shared_mapping_range(mapping, at, pages, at, bitmap, &start, &end);
		cond_resched();
	}
	kfree(bitmap);
	return true;
}

#ifdef VIRTAX_TEST_HOOKS
#include <linux/delay.h>
#include <linux/jiffies.h>
#include <linux/mmu_notifier.h>
#include <linux/moduleparam.h>
#include <linux/mutex.h>

/*
 * For the module's tests: holds a zap of a process's mapping after the
 * kernel cleared its entries and counted its pages unmapped, and before it
 * tells the processors to let go of them (tlb_finish_mmu): a notifier's
 * invalidate_range_end comes between the two. An address written to
 * hold_zap_at by a process watches that process's memory, 0 lets go of it;
 * hold_zap_flush set to 1 then holds the next zap of a range that holds the
 * address, reading 2 while held, until set to 0 (ten seconds at most).
 */
static uint hold_zap_flush;
module_param(hold_zap_flush, uint, 0600);
MODULE_PARM_DESC(hold_zap_flush, "for tests: 1 holds the next zap of a range holding hold_zap_at between its clear and its flush, reading 2 while held, until set to 0");

static unsigned long hold_zap_address;
static struct mmu_notifier *hold_zap_watching;
static DEFINE_MUTEX(hold_zap_mutex);

static void virtax_hold_zap_end(struct mmu_notifier *watching, const struct mmu_notifier_range *range)
{
	unsigned long at = READ_ONCE(hold_zap_address);
	unsigned long until = jiffies + 10 * HZ;

	if (range->event != MMU_NOTIFY_CLEAR || !mmu_notifier_range_blockable(range))
		return;
	if (at < range->start || at >= range->end)
		return;
	if (cmpxchg(&hold_zap_flush, 1, 2) != 1)
		return;
	while (READ_ONCE(hold_zap_flush) == 2 && time_before(jiffies, until))
		msleep(1);
}

static struct mmu_notifier *virtax_hold_zap_alloc(struct mm_struct *mm)
{
	struct mmu_notifier *watching = kzalloc(sizeof(*watching), GFP_KERNEL);

	return watching ? watching : ERR_PTR(-ENOMEM);
}

static void virtax_hold_zap_free(struct mmu_notifier *watching)
{
	kfree(watching);
}

static const struct mmu_notifier_ops virtax_hold_zap_ops = {
	.invalidate_range_end = virtax_hold_zap_end,
	.alloc_notifier = virtax_hold_zap_alloc,
	.free_notifier = virtax_hold_zap_free,
};

static void virtax_hold_zap_watch(struct mmu_notifier *watching, unsigned long at)
{
	mutex_lock(&hold_zap_mutex);
	if (hold_zap_watching)
		mmu_notifier_put(hold_zap_watching);
	hold_zap_watching = watching;
	WRITE_ONCE(hold_zap_address, at);
	mutex_unlock(&hold_zap_mutex);
}

static int virtax_hold_zap_at_set(const char *value, const struct kernel_param *param)
{
	struct mmu_notifier *watching = NULL;
	unsigned long at;
	int error = kstrtoul(value, 0, &at);

	if (error)
		return error;
	if (at) {
		if (!current->mm)
			return -EINVAL;
		watching = mmu_notifier_get(&virtax_hold_zap_ops, current->mm);
		if (IS_ERR(watching))
			return PTR_ERR(watching);
	}
	virtax_hold_zap_watch(watching, at);
	return 0;
}

static int virtax_hold_zap_at_get(char *buffer, const struct kernel_param *param)
{
	return sysfs_emit(buffer, "%lu\n", READ_ONCE(hold_zap_address));
}

static const struct kernel_param_ops virtax_hold_zap_at_ops = {
	.set = virtax_hold_zap_at_set,
	.get = virtax_hold_zap_at_get,
};
module_param_cb(hold_zap_at, &virtax_hold_zap_at_ops, NULL, 0600);
MODULE_PARM_DESC(hold_zap_at, "for tests: an address in the writing process's memory whose next zap hold_zap_flush holds; 0 for none");

static void virtax_hold_zap_exit(void)
{
	WRITE_ONCE(hold_zap_flush, 0);
	virtax_hold_zap_watch(NULL, 0);
	mmu_notifier_synchronize();
}
#else
static void virtax_hold_zap_exit(void)
{
}
#endif

static int virtax_init_fs_context(struct fs_context *context)
{
	return init_pseudo(context, VIRTAX_MAGIC) ? 0 : -ENOMEM;
}

static struct file_system_type virtax_fs = {
	.name = "virtax",
	.init_fs_context = virtax_init_fs_context,
	.kill_sb = kill_anon_super,
};

int virtax_inodes_init(void)
{
	virtax_mount = kern_mount(&virtax_fs);
	return IS_ERR(virtax_mount) ? PTR_ERR(virtax_mount) : 0;
}

void virtax_inodes_exit(void)
{
	virtax_hold_zap_exit();
	kern_unmount(virtax_mount);
}

/* Whether any mapping of the memory whose inode this is exists, of any region in it. */
bool virtax_inode_mapped(struct inode *inode)
{
	return mapping_mapped(inode->i_mapping);
}
