# Node.js Task Queue

## What This Is
This is a simple, robust in-memory asynchronous task queue for Node.js. It allows you to manage and execute a collection of asynchronous tasks with a controlled concurrency level, automatic retry logic, and real-time event tracking.

## Architecture Decisions

### Why `Promise.allSettled` over `Promise.all`
- **Resilience to Failure**: `Promise.all` short-circuits and rejects immediately as soon as one promise rejects. In a task queue, we want independent tasks to run. If one task in a batch fails, it shouldn't interrupt the execution of the remaining tasks in the same batch. `Promise.allSettled` ensures that all promises in a concurrent batch reach completion (either fulfilled or rejected) before the queue moves to the next batch.

### Why exponential backoff with jitter
- **Avoiding Congestion**: When a service or database is overloaded, immediately retrying failed requests at the same time usually worsens the congestion (the "thundering herd" problem). 
- **Exponential Backoff**: By doubling the wait time between successive retries (`waitTime * Math.pow(2, r)`), we give the target system more time to recover.
- **Jitter**: Adding a random noise (`Math.random() * 1000`) spreads out the retries across a time window, preventing synchronized retry attempts and significantly lowering resource contention.

### Why `EventEmitter`
- **Loose Coupling**: It decouples the execution logic of the queue from monitoring, logging, and side effects.
- **Real-time Observation**: By emitting events like `taskAdded`, `taskStart`, `taskRetry`, `taskComplete`, `error`, and `drain`, external code can track the internal lifecycle of the queue gracefully without polling or deep integration.

## How To Use It

### Code Example

```javascript
const EventEmitter = require('events');

// Import/Paste the TaskQueue class here

const queue = new TaskQueue(3); // Limit to 3 concurrent tasks

// Listen to events
queue.on('taskAdded', ({ total }) => {
    console.log(`Task added. Current queue size: ${total}`);
});

queue.on('taskStart', ({ id }) => {
    console.log(`Task ${id} started`);
});

queue.on('taskRetry', ({ id, iteration, delay }) => {
    console.log(`Task ${id} retrying (Attempt: ${iteration}). Waiting: ${Math.round(delay)}ms`);
});

queue.on('taskComplete', ({ id, result }) => {
    console.log(`Task ${id} completed with result:`, result);
});

queue.on('error', (err) => {
    console.error('Task Error:', err.message);
});

queue.on('drain', () => {
    console.log('All queued tasks have finished processing.');
});

// 1. Add a successful task
queue.add('task-1', () => 
    new Promise(resolve => setTimeout(() => resolve('Success Data'), 1000))
);

// 2. Add a task with dynamic retry configuration
queue.add('task-failing', () => 
    Promise.reject(new Error('API connection refused')), 
    {
        retries: 3,    // Number of times to retry
        waitTime: 1000 // Base wait time in milliseconds for backoff
    }
);
```

### Sample Output

```text
task added, queue size: 1
task task-1 started
task added, queue size: 1
task added, queue size: 2
task added, queue size: 3
task task-1 done: result 1
task task-2 started
task task-3 started
task task-4 started
task task-4 retrying 1, waited: 1691.1319131119549ms
task task-2 done: result 2
task task-3 done: result 3
task task-4 retrying 2, waited: 2515.503906445995ms
task failed: task-4 failed: task 4 failed
all tasks complete
```
