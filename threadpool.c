#include <stdio.h>
#include <pthread.h>
#include <stdint.h>
#include <stddef.h>
#include <stdlib.h>
#include "threadpool.h"

typedef struct task_t  // 任务
{
    handler_pt func; 
    void *arg;
} task_t;

typedef struct task_queue_t // 任务队列
{
    uint32_t head; // 无符号int
    uint32_t tail;
    uint32_t count; // 任务队列中任务的数量
    task_t *queue; //  循环任务链表
} task_queue_t;

struct thread_pool_t // 线程池
{
    pthread_mutex_t mutex;
    pthread_cond_t condition; // 条件变量
    pthread_t *threads;
    task_queue_t task_queue;

    int closed; // 线程池是否关闭标志
    int started; // 当前运行的线程数

    int thrd_count; // 线程数量
    int queue_size; // 任务队列大小
};

static void *thread_worker(void *thrd_pool);
static void thread_pool_free(thread_pool_t *pool);

thread_pool_t *thread_pool_create(int thrd_count, int queue_size) //线程数量 任务数量
{
    thread_pool_t *pool;  // 线程池结构体

    if (thrd_count <= 0 || queue_size <= 0)
    {
        return NULL;
    }

    pool = (thread_pool_t *)malloc(sizeof(*pool)); // 分配内存
    if (pool == NULL)
    {
        return NULL;
    }

    pool->thrd_count = 0;
    pool->queue_size = queue_size;
    pool->task_queue.head = 0;
    pool->task_queue.tail = 0;
    pool->task_queue.count = 0;

    pool->started = pool->closed = 0;

    pool->task_queue.queue = (task_t *)malloc(sizeof(task_t) * queue_size); //分配任务数量 
    if (pool->task_queue.queue == NULL)
    {
        // TODO: free pool
        return NULL;
    }

    pool->threads = (pthread_t *)malloc(sizeof(pthread_t) * thrd_count); // 分配线程数组
    if (pool->threads == NULL)
    {
        // TODO: free pool
        return NULL;
    }

    int i = 0;
    for (; i < thrd_count; i++)
    {
        if (pthread_create(&(pool->threads[i]), NULL, thread_worker, (void *)pool) != 0)//
        {
            // TODO: free pool
            return NULL;
        }
        pool->thrd_count++;
        pool->started++;
    }
    return pool;
}

int thread_pool_post(thread_pool_t *pool, handler_pt func, void *arg) // 添加任务
{
    if (pool == NULL || func == NULL)
    {
        return -1;
    }

    task_queue_t *task_queue = &(pool->task_queue); //

    if (pthread_mutex_lock(&(pool->mutex)) != 0)
    {
        return -2;
    }

    if (pool->closed) // 线程池是否关闭  0开1关
    {
        pthread_mutex_unlock(&(pool->mutex)); //
        return -3;
    }

    if (task_queue->count == pool->queue_size) // 任务队列是否满
    {
        pthread_mutex_unlock(&(pool->mutex));
        return -4;
    }
    
    //！！！！！！！    ！！！！！
    task_queue->queue[task_queue->tail].func = func;  // 添加任务
    task_queue->queue[task_queue->tail].arg = arg;
    task_queue->tail = (task_queue->tail + 1) % pool->queue_size; // 循环+1 
    task_queue->count++;    //任务数量+1

    if (pthread_cond_signal(&(pool->condition)) != 0) // 唤醒线程
    {
        pthread_mutex_unlock(&(pool->mutex));
        return -5;
    }
    pthread_mutex_unlock(&(pool->mutex));
    return 0;
}

//线程池释放 
static void thread_pool_free(thread_pool_t *pool)
{
    if (pool == NULL || pool->started > 0)
    {
        return;
    }
    
    if (pool->threads) //如果还有线程存在
    {
        free(pool->threads);  
        pool->threads = NULL;
        
        
        pthread_mutex_destroy(&pool->mutex);//销毁互斥锁，释放相关资源
        pthread_cond_destroy(&pool->condition);//....
    }

    if (pool->task_queue.queue)
    {
        free(pool->task_queue.queue);
        pool->task_queue.queue = NULL;
    }
    free(pool);
}

int wait_all_done(thread_pool_t *pool)
{
    int i, ret = 0;
    for (i = 0; i < pool->thrd_count; i++)
    {
        if (pthread_join(pool->threads[i], NULL) != 0)
        {
            ret = 1;
        }
    }
    return ret;
}

int thread_pool_destroy(thread_pool_t *pool)
{
    if (pool == NULL)
    {
        return -1;
    }

    if (pthread_mutex_lock(&(pool->mutex)) != 0)
    {
        return -2;
    }

    if (pool->closed)
    {
        thread_pool_free(pool);
        return -3;
    }

    pool->closed = 1;

    if (pthread_cond_broadcast(&(pool->condition)) != 0 ||
        pthread_mutex_unlock(&(pool->mutex)) != 0)
    {
        thread_pool_free(pool);
        return -4;
    }

    wait_all_done(pool);

    thread_pool_free(pool);
    return 0;
}

static void *thread_worker(void *thrd_pool) // 线程执行函数  void* void*
{
    thread_pool_t *pool = (thread_pool_t *)thrd_pool; // 线程池
    task_queue_t *que; // 任务队列
    task_t task; // 任务
    for (;;)
    {
        pthread_mutex_lock(&(pool->mutex)); 
        que = &pool->task_queue; 
        // 虚假唤醒   linux  pthread_cond_signal
        // linux 可能被信号唤醒
        // 业务逻辑不严谨，被其他线程抢了该任务
        while (que->count == 0 && pool->closed == 0)  //有任务就做
        {
            // pthread_mutex_unlock(&(pool->mutex))
            // 阻塞在 condition
            // ===================================
            // 解除阻塞
            // pthread_mutex_lock(&(pool->mutex));
            pthread_cond_wait(&(pool->condition), &(pool->mutex)); // 阻塞在条件变量上
        }
        if (pool->closed == 1)
            break;
        // 获取任务
        task = que->queue[que->head];
        que->head = (que->head + 1) % pool->queue_size;
        que->count--; // 任务数量-1
        pthread_mutex_unlock(&(pool->mutex));
        task.func(task.arg);  //执行任务 
    }
    pool->started--;
    pthread_mutex_unlock(&(pool->mutex));
    pthread_exit(NULL); // 终止线程   自己调用结束
    return NULL;
}