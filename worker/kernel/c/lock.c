#include <linux/delay.h>
#include <linux/mutex.h>
#include <linux/slab.h>

#include "virtax.h"

static DEFINE_MUTEX(virtax_mutex);

void virtax_lock(void)
{
	mutex_lock(&virtax_mutex);
}

void virtax_unlock(void)
{
	mutex_unlock(&virtax_mutex);
}

struct mutex *virtax_buckets_new(u32 count)
{
	struct mutex *table = kvmalloc_array(count, sizeof(*table), GFP_KERNEL);
	u32 bucket;

	if (!table)
		return NULL;
	for (bucket = 0; bucket < count; bucket++)
		mutex_init(&table[bucket]);
	return table;
}

void virtax_buckets_free(struct mutex *table)
{
	kvfree(table);
}

void virtax_bucket_lock(struct mutex *table, u32 bucket)
{
	mutex_lock(&table[bucket]);
}

void virtax_bucket_unlock(struct mutex *table, u32 bucket)
{
	mutex_unlock(&table[bucket]);
}

void virtax_full_barrier(void)
{
	smp_mb();
}

void virtax_nap(void)
{
	usleep_range(500, 1000);
}
