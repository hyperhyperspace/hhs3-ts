import { DedupQueue, PriorityQueue, Queue, testing } from "@hyper-hyper-space/hhs3_util";

const { assertEquals, assertTrue } = testing;

export const queueSuite = {
    title: "util queues",
    tests: [
        {
            name: "Queue preserves FIFO order",
            invoke: async () => {
                const q = new Queue<number>();
                q.enqueue(1);
                q.enqueue(2);
                q.enqueue(3);
                assertEquals(q.size(), 3);
                assertEquals(q.peek(), 1);
                assertEquals(q.dequeue(), 1);
                assertEquals(q.dequeue(), 2);
                assertEquals(q.peek(), 3);
                assertEquals(q.dequeue(), 3);
                assertTrue(q.isEmpty());
            },
        },
        {
            name: "DedupQueue ignores duplicate enqueues",
            invoke: async () => {
                const q = new DedupQueue<string>();
                q.enqueue("a");
                q.enqueue("a");
                q.enqueue("b");
                assertEquals(q.size(), 2);
                assertEquals(q.dequeue(), "a");
                assertEquals(q.dequeue(), "b");
                assertTrue(q.isEmpty());
            },
        },
        {
            name: "PriorityQueue serves lowest priority value first",
            invoke: async () => {
                const q = new PriorityQueue<string>();
                q.enqueue("low", 10);
                q.enqueue("high", 1);
                q.enqueue("mid", 5);
                assertEquals(q.dequeue(), "high");
                assertEquals(q.dequeue(), "mid");
                assertEquals(q.dequeue(), "low");
            },
        },
    ],
};