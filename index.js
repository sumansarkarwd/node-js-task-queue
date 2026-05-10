const EventEmitter = require('events');

class TaskQueue extends EventEmitter {
    constructor(concurrency = 3) {
        super();
        this.tasks = [];
        this.running = false;
        this.concurrency = concurrency;
    }

    add(id, fn, options) {
        this.tasks.push({ id, fn, options });
        this.emit('taskAdded', { total: this.tasks.length });
        if (!this.running) this.run();
    }

    async run() {
        this.running = true;

        while (this.tasks.length > 0) {
            const batch = [];

            for (let c = 0; c < this.concurrency; c++) {
                if (this.tasks.length) {
                    batch.push(this.tasks.shift());
                }
            }

            await Promise.allSettled(batch.map(async (task) => {
                await this.runSingleTaskWithRetry(task)
            }));
        }

        this.running = false;
        this.emit('drain');
    }

    async runSingleTaskWithRetry(task) {
        this.emit('taskStart', { id: task.id });
        try {
            const result = await task.fn();
            this.emit('taskComplete', { id: task.id, result });
        } catch (err) {
            if (!Number.isInteger(task.options?.retries)) {
                this.emit('error', new Error(`${task.id} failed: ${err.message}`));
            } else {
                const retries = task.options?.retries
                for (let r = 0; r < retries; r++) {
                    const jitter = Math.random() * 1000;
                    const delay = task.options.waitTime * Math.pow(2, r) + jitter;
                    this.emit('taskRetry', { id: task.id, iteration: r + 1, delay })
                    try {
                        await new Promise((res) => setTimeout(() => res(), delay))
                        const result = await task.fn();
                        this.emit('taskComplete', { id: task.id, result });
                        return;
                    } catch (error) {
                        if (r === retries - 1) {
                            this.emit('error', new Error(`${task.id} failed: ${error.message}`));
                        }
                    }
                }
            }
        }
    }
}

// Usage
const queue = new TaskQueue(3);

// Events to emit
queue.on('taskAdded', ({ total }) => {
    console.log(`task added, queue size: ${total}`);
});

queue.on('taskStart', ({ id }) => {
    console.log(`task ${id} started`);
});

queue.on('taskRetry', ({ id, iteration, delay }) => {
    console.log(`task ${id} retrying ${iteration}, waited: ${delay}ms`);
});

queue.on('taskComplete', ({ id, result }) => {
    console.log(`task ${id} done:`, result);
});

queue.on('drain', () => {
    console.log('all tasks complete');
});

queue.on('error', (err) => {
    console.error('task failed:', err.message);
});

// Add tasks
queue.add('task-1', () =>
    new Promise(res => setTimeout(() => res('result 1'), 1000))
);
queue.add('task-2', () =>
    new Promise(res => setTimeout(() => res('result 2'), 500))
);
queue.add('task-3', () =>
    new Promise(res => setTimeout(() => res('result 3'), 800))
);
queue.add('task-4', () =>
    Promise.reject(new Error('task 4 failed')), {
    retries: 2,
    waitTime: 1000,
}
);