#include <linux/atomic.h>
#include <linux/spinlock.h>
#include <linux/refcount.h>
#include <linux/highmem.h>
#include <linux/slab.h>
#include <linux/xarray.h>

#include "virtax.h"

static atomic64_t virtax_held = ATOMIC64_INIT(0);

/*
 * A layer's pages: the xarray first, so that a store is its xarray to every
 * caller, then how many pages it holds in memory and how many it has put
 * away, kept where those change, for the regions listing.
 */
struct virtax_store {
	struct xarray pages;
	atomic64_t held;
	atomic64_t away;
	/* Its layer's, and one for each slot of a batch not yet written back. */
	refcount_t refs;
	/* Set once the store is emptied: nothing is put back in it after. */
	spinlock_t emptying;
	bool empty;
};

static struct virtax_store *virtax_store_of(struct xarray *store)
{
	return container_of(store, struct virtax_store, pages);
}

u64 virtax_held_pages(void)
{
	return atomic64_read(&virtax_held);
}

void virtax_store_counts(struct xarray *store, u64 *held, u64 *away)
{
	*held = atomic64_read(&virtax_store_of(store)->held);
	*away = atomic64_read(&virtax_store_of(store)->away);
}

static void virtax_holds(struct xarray *store, u64 pages)
{
	if (!pages)
		return;
	atomic64_add(pages, &virtax_held);
	atomic64_add(pages, &virtax_store_of(store)->held);
}

static void virtax_gone(struct xarray *store, u64 pages)
{
	if (!pages)
		return;
	atomic64_sub(pages, &virtax_held);
	atomic64_sub(pages, &virtax_store_of(store)->held);
	virtax_away_freed();
}

static void virtax_away_counted(struct xarray *store, s64 slots)
{
	atomic64_add(slots, &virtax_store_of(store)->away);
}

/* The zero page stands for a run written as zeros; it holds no memory of its own. */
static bool virtax_counted(void *entry)
{
	return entry && !xa_is_value(entry) && entry != virtax_zero_page();
}

/*
 * A page put away is an entry of its store that says its slot plus one in
 * the low VIRTAX_SLOT_BITS bits and, above them, the writing it was put away
 * in: each put-away is a new writing. So an entry looked at before a read of
 * its slot and again after it says whether the bytes read are that very
 * writing's, and not of the slot freed and taken again meanwhile, for this
 * page or another, while the read was on its way.
 *
 * The writing has 31 bits: it comes round to the same value after 2^31
 * put-aways, over an hour of putting away at 2 GB/s, so a read is fooled
 * only if it lasts that long and its page is then put away in the same
 * slot with the same writing. The Zig (Away.zig) has the same bits.
 */
#define VIRTAX_SLOT_BITS 32
#define VIRTAX_SLOT_MASK ((1ULL << VIRTAX_SLOT_BITS) - 1)
/* The writing takes every bit an entry has left: an xarray value holds 63. */
#define VIRTAX_WRITINGS (1ULL << (63 - VIRTAX_SLOT_BITS))

static_assert(BITS_PER_XA_VALUE == 63, "a put-away entry's slot and writing fill an xarray value's 63 bits");

static atomic64_t virtax_writing = ATOMIC64_INIT(0);

/* The whole entry put away: its slot plus one and its writing; 0 for none. */
static u64 virtax_entry_of(void *entry)
{
	return xa_is_value(entry) ? xa_to_value(entry) : 0;
}

/* The slot plus one an entry is put away in; 0 for none. */
static u64 virtax_slot_of(void *entry)
{
	return virtax_entry_of(entry) & VIRTAX_SLOT_MASK;
}

void *virtax_store_new(void)
{
	struct virtax_store *store = kzalloc(sizeof(*store), GFP_KERNEL);

	if (!store)
		return NULL;
	xa_init(&store->pages);
	refcount_set(&store->refs, 1);
	spin_lock_init(&store->emptying);
	return &store->pages;
}

/* Keeps the store's memory, not its pages, for a batch's slot taken from it. */
void virtax_store_hold(struct xarray *store)
{
	refcount_inc(&virtax_store_of(store)->refs);
}

void virtax_store_put(struct xarray *store)
{
	if (refcount_dec_and_test(&virtax_store_of(store)->refs))
		kfree(virtax_store_of(store));
}

/* How many entries an emptying walks before it says what it gave back. */
#define VIRTAX_FREED_AT_ONCE 1024

/*
 * Counts what an emptying walk gave back so far: `held` and the keep's
 * arithmetic see the pages go as they go, not only once a large layer's
 * walk ends.
 */
static void virtax_store_freed(struct xarray *store, u64 *pages, u64 *slots)
{
	if (*pages) {
		atomic64_sub(*pages, &virtax_held);
		atomic64_sub(*pages, &virtax_store_of(store)->held);
		virtax_away_freed();
	}
	if (*slots)
		virtax_away_counted(store, -(s64)*slots);
	*pages = 0;
	*slots = 0;
}

void virtax_store_free(struct xarray *store)
{
	unsigned long index;
	u64 pages = 0;
	u64 slots = 0;
	u64 seen = 0;
	void *entry;

	spin_lock(&virtax_store_of(store)->emptying);
	virtax_store_of(store)->empty = true;
	spin_unlock(&virtax_store_of(store)->emptying);

	xa_for_each(store, index, entry) {
		u64 slot = virtax_slot_of(entry);

		if (!xa_is_value(entry)) {
			if (virtax_counted(entry))
				pages++;
			put_page(entry);
		} else if (slot) {
			virtax_away_free_slot(slot - 1);
			slots++;
		}
		if (++seen % VIRTAX_FREED_AT_ONCE == 0)
			virtax_store_freed(store, &pages, &slots);
		cond_resched();
	}
	xa_destroy(store);
	virtax_store_freed(store, &pages, &slots);
	atomic64_set(&virtax_store_of(store)->held, 0);
	atomic64_set(&virtax_store_of(store)->away, 0);
	/*
	 * Empty now, every page and slot given back; a batch still writing back
	 * a page of it holds its memory until it is done, and finds nothing to
	 * put the page back in.
	 */
	virtax_store_put(store);
}

struct page *virtax_store_get(struct xarray *store, u64 index)
{
	void *entry = xa_load(store, index);

	return xa_is_value(entry) ? NULL : entry;
}

static struct page *virtax_store_get_held(struct xarray *store, u64 index, u64 *put_away)
{
	struct page *page = NULL;
	void *entry;

	rcu_read_lock();
	for (;;) {
		entry = xa_load(store, index);
		*put_away = virtax_entry_of(entry);
		if (!entry || xa_is_value(entry)) {
			page = NULL;
			break;
		}
		page = entry;
		if (get_page_unless_zero(page)) {
			if (xa_load(store, index) == entry)
				break;
			put_page(page);
		}
	}
	rcu_read_unlock();
	return page;
}

/*
 * The page at `index` with a reference of the caller's, or NULL: for a reader
 * that holds no lock a writer of the store takes, whose page may be replaced
 * and freed meanwhile (the away thread on a layer being handed in).
 */
struct page *virtax_store_get_ref(struct xarray *store, u64 index)
{
	u64 put_away;

	return virtax_store_get_held(store, index, &put_away);
}

u64 virtax_store_slot(struct xarray *store, u64 index)
{
	return virtax_slot_of(xa_load(store, index));
}

u64 virtax_store_entry(struct xarray *store, u64 index)
{
	return virtax_entry_of(xa_load(store, index));
}

/*
 * The page at `index`, or NULL with the whole entry it is put away as in
 * `*entry` (0 where the store has neither): one load answers both, so that a
 * page brought back between two looks is never taken for one the store does
 * not have.
 */
struct page *virtax_store_look(struct xarray *store, u64 index, u64 *entry)
{
	void *found = xa_load(store, index);

	*entry = virtax_entry_of(found);
	return xa_is_value(found) ? NULL : found;
}

bool virtax_store_absent(struct xarray *store, u64 index)
{
	void *entry = xa_load(store, index);

	return xa_is_value(entry) && xa_to_value(entry) == 0;
}

struct page *virtax_store_offer(struct xarray *store, u64 index, struct page *page, int *failed)
{
	void *old = xa_cmpxchg(store, index, NULL, page, GFP_KERNEL);

	if (xa_is_err(old)) {
		*failed = xa_err(old);
		return NULL;
	}
	if (!old) {
		virtax_holds(store, virtax_counted(page));
		return page;
	}
	return xa_is_value(old) ? NULL : old;
}

/*
 * Lays the fresh pages of a write into the store in one pass under its
 * lock: `pages[i]` at `first + i` where `fresh[i]`, each already holding the
 * write's bytes. A page laid is the store's, and its `fresh` is cleared;
 * every page past a failure stays the caller's. A page the store holds at
 * that place is replaced, never written in place: the away thread may be
 * writing it to the put-away file meanwhile, and its put-away then finds the
 * entry changed and gives the slot up. Where this write covers that page in
 * part, its other bytes are first copied into this write's page. A page put
 * away (by the away thread, or by an earlier hand-in that was cut off)
 * that this write covers whole is replaced too, and the slot is given back
 * by this write, as by every changer of an entry. A put-away page this
 * write covers only in part (its other bytes are in the slot), a mark or the
 * zero page (which no layer being handed in holds) fails the write there.
 * `*laid` says how many of the pages were dealt with.
 */
int virtax_store_lay(struct xarray *store, u64 first, u64 count, struct page **pages, bool *fresh,
		     u64 offset, u64 bytes, u64 *laid)
{
	XA_STATE(xas, store, first);
	u64 at = 0;
	u64 counted = 0;
	u64 replaced = 0;
	int failed = 0;

	do {
		xas_lock(&xas);
		for (; at < count; at++) {
			void *entry;

			if (!fresh[at])
				continue;
			xas_set(&xas, first + at);
			entry = xas_load(&xas);
			if (entry) {
				u64 from = at ? 0 : offset;
				u64 to = min_t(u64, PAGE_SIZE, offset + bytes - at * PAGE_SIZE);
				u64 slot = virtax_slot_of(entry);
				void *own;

				if (slot && from == 0 && to == PAGE_SIZE) {
					/* Replacing an entry that is there needs no node. */
					xas_store(&xas, pages[at]);
					if (xas_error(&xas))
						break;
					fresh[at] = false;
					counted++;
					virtax_away_counted(store, -1);
					virtax_away_free_slot(slot - 1);
					continue;
				}
				if (!virtax_counted(entry)) {
					failed = -ENOMEM;
					break;
				}
				if (from != 0 || to != PAGE_SIZE) {
					void *was = kmap_local_page(entry);

					own = kmap_local_page(pages[at]);
					memcpy(own, was, from);
					memcpy(own + to, was + to, PAGE_SIZE - to);
					kunmap_local(own);
					kunmap_local(was);
				}
				/* Replacing an entry that is there needs no node. */
				xas_store(&xas, pages[at]);
				if (xas_error(&xas))
					break;
				fresh[at] = false;
				counted++;
				replaced++;
				put_page(entry);
				continue;
			}
			xas_store(&xas, pages[at]);
			if (xas_error(&xas))
				break;
			fresh[at] = false;
			counted++;
		}
		xas_unlock(&xas);
		/*
		 * Called on every way out of the pass, as xarray's own users do:
		 * with no node wanted it gives back one made ahead and answers
		 * false; only a store that lacked memory for a node is tried again.
		 */
	} while (xas_nomem(&xas, GFP_KERNEL));
	if (!failed && at < count)
		failed = xas_error(&xas) ?: -ENOMEM;
	virtax_holds(store, counted);
	virtax_gone(store, replaced);
	*laid = at;
	return failed;
}

/*
 * Puts the page in the slot's place. The store's reference to the page goes
 * to the caller, which keeps the page until the slot's batch is written
 * back, and drops it then, or puts it back with virtax_store_restore.
 */
bool virtax_store_put_away(struct xarray *store, u64 index, struct page *page, u64 slot)
{
	u64 writing = (u64)atomic64_inc_return(&virtax_writing) % VIRTAX_WRITINGS;
	void *old = xa_cmpxchg(store, index, page, xa_mk_value((writing << VIRTAX_SLOT_BITS) | (slot + 1)), GFP_KERNEL);

	if (old != page)
		return false;
	virtax_gone(store, virtax_counted(page));
	virtax_away_counted(store, 1);
	return true;
}

/*
 * Puts a kept page back in its slot's place, its batch's write-back having
 * failed, taking the caller's reference; false when the entry is no longer
 * that slot (brought back or taken meanwhile) or the store is being emptied,
 * and the reference stays the caller's. Then whoever changed the entry, or
 * the emptying walk, gives the slot back.
 */
bool virtax_store_restore(struct xarray *store, u64 index, u64 slot, struct page *page)
{
	struct virtax_store *whole = virtax_store_of(store);
	bool restored = false;

	/*
	 * Under `emptying`, so that a store being emptied (its layer gone) gets
	 * no page back behind its walk, and the page is counted before that
	 * walk can take it away again. The entry exists, so replacing it needs
	 * no memory; the counts are atomics, so nothing here sleeps or locks.
	 * The entry is matched by its slot alone: the slot is still the batch's,
	 * never freed or taken again, so the entry naming it is its writing.
	 */
	spin_lock(&whole->emptying);
	if (!whole->empty) {
		void *was = xa_load(store, index);

		if (virtax_slot_of(was) == slot + 1)
			restored = xa_cmpxchg(store, index, was, page, GFP_NOWAIT) == was;
	}
	if (restored) {
		virtax_holds(store, 1);
		virtax_away_counted(store, -1);
	}
	spin_unlock(&whole->emptying);
	return restored;
}

/*
 * Puts `page`, read from the writing `entry` names, in its place, if the
 * entry is still that very writing; else the page there now, or NULL when
 * the entry is put away again or gone, for the caller to look again.
 */
struct page *virtax_store_bring(struct xarray *store, u64 index, u64 entry, struct page *page, bool *brought)
{
	void *old = xa_cmpxchg(store, index, xa_mk_value(entry), page, GFP_KERNEL);

	*brought = false;
	if (xa_is_err(old))
		return NULL;
	if (old == xa_mk_value(entry)) {
		virtax_holds(store, 1);
		virtax_away_counted(store, -1);
		*brought = true;
		return page;
	}
	return xa_is_value(old) ? NULL : old;
}

struct page *virtax_store_take(struct xarray *store, u64 index)
{
	void *entry = xa_erase(store, index);
	u64 slot = virtax_slot_of(entry);

	if (slot) {
		virtax_away_free_slot(slot - 1);
		virtax_away_counted(store, -1);
	}
	if (!entry || xa_is_value(entry))
		return NULL;
	virtax_gone(store, virtax_counted(entry));
	return entry;
}

bool virtax_store_drop(struct xarray *store, u64 index, struct page *page)
{
	void *old = xa_cmpxchg(store, index, page, NULL, GFP_KERNEL);

	if (old != page)
		return false;
	put_page(page);
	virtax_gone(store, virtax_counted(page));
	return true;
}

int virtax_store_set(struct xarray *store, u64 index, struct page *page)
{
	void *old;

	if (page == virtax_zero_page())
		get_page(page);
	old = xa_store(store, index, page, GFP_KERNEL);
	if (xa_is_err(old)) {
		if (page == virtax_zero_page())
			put_page(page);
		return xa_err(old);
	}
	virtax_holds(store, virtax_counted(page));
	if (old && !xa_is_value(old)) {
		bool counted = virtax_counted(old);

		put_page(old);
		virtax_gone(store, counted);
	} else if (virtax_slot_of(old)) {
		virtax_away_free_slot(virtax_slot_of(old) - 1);
		virtax_away_counted(store, -1);
	}
	return 0;
}

struct page *virtax_store_unzero(struct xarray *store, u64 index, struct page *page)
{
	void *old = xa_cmpxchg(store, index, virtax_zero_page(), page, GFP_KERNEL);

	if (old != virtax_zero_page())
		return xa_is_err(old) || xa_is_value(old) ? NULL : old;
	put_page(old);
	virtax_holds(store, 1);
	return page;
}

void virtax_store_mark_absent(struct xarray *store, u64 index)
{
	xa_cmpxchg(store, index, NULL, xa_mk_value(0), GFP_KERNEL);
}

bool virtax_store_next(struct xarray *store, u64 *index)
{
	unsigned long found;
	void *entry;

	cond_resched();
	xa_for_each_start(store, found, entry, *index) {
		if (!xa_is_value(entry) || xa_to_value(entry)) {
			*index = found;
			return true;
		}
	}
	return false;
}

bool virtax_store_next_page(struct xarray *store, u64 *index)
{
	unsigned long found;
	void *entry;

	xa_for_each_start(store, found, entry, *index) {
		if (!xa_is_value(entry)) {
			*index = found;
			return true;
		}
	}
	return false;
}

/*
 * The page at `index` copied into `bounce`, or NULL: where the store has no
 * page there (`*failed` 0), or where it is put away and its slot could not be
 * read (`*failed` -EIO), the entry still that very writing. A page that cannot
 * be read back is never given out as zeros: whatever asks for it fails.
 */
static struct page *virtax_store_read_or_fail(struct xarray *store, u64 index, struct page *bounce, int *failed)
{
	*failed = 0;
	for (;;) {
		u64 put_away;
		struct page *page = virtax_store_get_held(store, index, &put_away);
		bool read;

		if (page) {
			copy_highpage(bounce, page);
			put_page(page);
			return bounce;
		}
		if (!put_away)
			return NULL;
		/*
		 * The bytes are the page's only if the entry is the same writing
		 * after the read: else, or when the read failed because the entry
		 * changed meanwhile (brought back, the file let go of), look again.
		 */
		read = virtax_away_read((put_away & VIRTAX_SLOT_MASK) - 1, bounce) == 0;
#ifdef VIRTAX_TEST_HOOKS
		if (read)
			virtax_away_hold_judged();
#endif
		if (virtax_store_entry(store, index) == put_away) {
			if (read)
				return bounce;
			*failed = -EIO;
			return NULL;
		}
	}
}

struct page *virtax_store_read(struct xarray *store, u64 index, struct page *bounce)
{
	int failed;

	return virtax_store_read_or_fail(store, index, bounce, &failed);
}

int virtax_store_export(struct xarray *store, struct file *file)
{
	struct page *bounce = alloc_page(GFP_KERNEL);
	unsigned long index;
	void *entry;
	int error;

	if (!bounce)
		return -ENOMEM;
	error = vfs_truncate(&file->f_path, 0);
	if (error)
		goto out;
	xa_for_each(store, index, entry) {
		loff_t position = (loff_t)index << PAGE_SHIFT;
		struct page *page;
		void *address;
		ssize_t written;

		if (xa_is_value(entry) && !xa_to_value(entry))
			continue;
		page = virtax_store_read_or_fail(store, index, bounce, &error);
		if (error)
			goto out;
		if (!page)
			continue;
		address = kmap_local_page(page);
		written = kernel_write(file, address, PAGE_SIZE, &position);
		kunmap_local(address);
		if (written != PAGE_SIZE) {
			error = written < 0 ? written : -EIO;
			goto out;
		}
		cond_resched();
	}
	error = vfs_fsync(file, 0);
out:
	__free_page(bounce);
	return error;
}
