#include <linux/delay.h>
#include <linux/moduleparam.h>
#include <linux/slab.h>
#include <linux/uaccess.h>

#include "abi.h"
#include "virtax.h"

#ifdef VIRTAX_TEST_HOOKS
/*
 * For the module's tests: set to 1, the next write() waits once it has let
 * the module's lock go, before it lays anything, until it is set to 0 again;
 * it reads 2 while that write waits.
 */
static uint hold_write;
module_param(hold_write, uint, 0600);
MODULE_PARM_DESC(hold_write, "for tests: 1 holds the next write() before it lays anything, reading 2 while held, until set to 0");

/*
 * For the module's tests: set to N, the next region is named as the N-th of
 * a module loaded anew, its load drawn again and its count N; it reads 0
 * once that region is named.
 */
static ulong as_loaded_anew;
module_param(as_loaded_anew, ulong, 0600);
MODULE_PARM_DESC(as_loaded_anew, "for tests: N names the next region as the N-th of a module loaded anew");

u64 virtax_names_as_loaded_anew(void)
{
	return xchg(&as_loaded_anew, 0);
}

void virtax_hold_write(void)
{
	if (cmpxchg(&hold_write, 1, 2) != 1)
		return;
	while (READ_ONCE(hold_write))
		msleep(1);
}

/*
 * For the module's tests: set to 1, the next streak of a written() call that
 * comes to this point waits there until it is set to 0 again; it reads 2
 * while that streak waits. hold_written_taken holds a streak whose marks are
 * taken, before it protects its pages; hold_written_protected one whose
 * pages are protected, before it clears their writable bits.
 */
static uint hold_written_taken;
module_param(hold_written_taken, uint, 0600);
MODULE_PARM_DESC(hold_written_taken, "for tests: 1 holds the next written() streak whose marks are taken, before it protects its pages, reading 2 while held, until set to 0");
static uint hold_written_protected;
module_param(hold_written_protected, uint, 0600);
MODULE_PARM_DESC(hold_written_protected, "for tests: 1 holds the next written() streak whose pages are protected, before it clears their writable bits, reading 2 while held, until set to 0");

static void virtax_hold(uint *hook)
{
	if (cmpxchg(hook, 1, 2) != 1)
		return;
	while (READ_ONCE(*hook))
		msleep(1);
}

void virtax_hold_written_taken(void)
{
	virtax_hold(&hold_written_taken);
}

void virtax_hold_written_protected(void)
{
	virtax_hold(&hold_written_protected);
}

/*
 * For the module's tests: set to 1, the next freeze that has put its new own
 * layer on top waits there, before it protects the region's pages, until it
 * is set to 0 again; it reads 2 while held. hold_copied: the next fault that
 * has copied a page up into the own layer waits there, before it looks at
 * what still maps the page below, holding its bucket. hold_freeze_faults: the
 * next freeze that has marked its pages and put its new chain in place waits
 * there, before it waits for the faults that loaded the chain before it.
 */
static uint hold_freeze_protect;
module_param(hold_freeze_protect, uint, 0600);
MODULE_PARM_DESC(hold_freeze_protect, "for tests: 1 holds the next freeze once its new own layer is on top, before it protects, reading 2 while held, until set to 0");
static uint hold_copied;
module_param(hold_copied, uint, 0600);
MODULE_PARM_DESC(hold_copied, "for tests: 1 holds the next fault that copied a page up, before it looks at what maps the page below, reading 2 while held, until set to 0");

static uint hold_freeze_faults;
module_param(hold_freeze_faults, uint, 0600);
MODULE_PARM_DESC(hold_freeze_faults, "for tests: 1 holds the next freeze once its new chain is in place, before it waits for faults on the chain before, reading 2 while held, until set to 0");

void virtax_hold_freeze_faults(void)
{
	virtax_hold(&hold_freeze_faults);
}

/*
 * For the module's tests: set to 1, the next merge that has gathered its
 * layers' pages, with the module's lock not held, waits there, before it
 * takes that lock to put the merged layer in place, until it is set to 0
 * again; it reads 2 while held. hold_merge_gathering: the next merge that
 * has brought its layers' pages back waits there, before it gathers them.
 */
static uint hold_merge_gathering;
module_param(hold_merge_gathering, uint, 0600);
MODULE_PARM_DESC(hold_merge_gathering, "for tests: 1 holds the next merge once it has brought its layers' pages back, before it gathers them, the module's lock not held, reading 2 while held, until set to 0");

void virtax_hold_merge_gathering(void)
{
	virtax_hold(&hold_merge_gathering);
}

static uint hold_merge_gathered;
module_param(hold_merge_gathered, uint, 0600);
MODULE_PARM_DESC(hold_merge_gathered, "for tests: 1 holds the next merge once it has gathered its layers' pages, before it takes the module's lock to put the merged layer in place, reading 2 while held, until set to 0");

void virtax_hold_merge_gathered(void)
{
	virtax_hold(&hold_merge_gathered);
}

void virtax_hold_freeze_protect(void)
{
	virtax_hold(&hold_freeze_protect);
}

void virtax_hold_copied(void)
{
	virtax_hold(&hold_copied);
}

/*
 * For the module's tests: set to 1, the next look for a page of a layer
 * under a region (not a region's own) that did not find it in memory waits
 * there, before it goes on with what it
 * found, until it is set to 0 again; it reads 2 while held.
 */
static uint hold_looked;
module_param(hold_looked, uint, 0600);
MODULE_PARM_DESC(hold_looked, "for tests: 1 holds the next look for a page of a layer under a region that did not find it in memory, before it goes on, reading 2 while held, until set to 0");

void virtax_hold_looked(void)
{
	virtax_hold(&hold_looked);
}

#endif

static long virtax_control_unlocked_ioctl(struct file *file, unsigned int command, unsigned long argument)
{
	size_t size = _IOC_SIZE(command);
	void *buffer;
	long result;

	if (_IOC_TYPE(command) != VIRTAX_KIND || _IOC_DIR(command) != (_IOC_READ | _IOC_WRITE))
		return -ENOTTY;
	buffer = kvmalloc(size, GFP_KERNEL);
	if (!buffer)
		return -ENOMEM;
	if (copy_from_user(buffer, (void __user *)argument, size)) {
		result = -EFAULT;
		goto out;
	}
	result = virtax_control_ioctl(command, buffer);
	if ((result == 0 || result == -ENOSPC) && copy_to_user((void __user *)argument, buffer, size))
		result = -EFAULT;
out:
	kvfree(buffer);
	return result;
}

static const struct file_operations virtax_control_operations = {
	.owner = THIS_MODULE,
	.unlocked_ioctl = virtax_control_unlocked_ioctl,
};

struct miscdevice virtax_control_device = {
	.minor = MISC_DYNAMIC_MINOR,
	.name = "virtax-control",
	.fops = &virtax_control_operations,
	.mode = 0600,
};
