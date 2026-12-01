<?php
/**
 * Queue 包测试 - 修正版
 */
require_once __DIR__ . '/../vendor/autoload.php';

use BoxPHP\Queue\Queue\QueueInterface;
use BoxPHP\Queue\Queue\RedisQueue;
use BoxPHP\Redis\Redis\RedisInterface;

echo "=== BoxPHP Queue Package Tests ===\n\n";
$passed = 0;
$failed = 0;

// Test 1: QueueInterface
echo "1. Queue Interface\n";
try {
    $queue = new class implements QueueInterface {
        private array $queues = [];
        private array $processing = [];
        
        public function push(string $queue, mixed $data, int $delay = 0): bool {
            if (!isset($this->queues[$queue])) $this->queues[$queue] = [];
            $this->queues[$queue][] = [
                'id' => uniqid('job_', true),
                'data' => $data,
                'created_at' => time(),
                'delay' => $delay,
            ];
            return true;
        }
        
        public function pop(string $queue, int $timeout = 0): ?array {
            if (empty($this->queues[$queue])) return null;
            $job = array_shift($this->queues[$queue]);
            $this->processing[$queue][$job['id']] = $job;
            return $job;
        }
        
        public function peek(string $queue, int $start = 0, int $count = 10): array {
            return array_slice($this->queues[$queue] ?? [], $start, $count);
        }
        
        public function size(string $queue): int {
            return count($this->queues[$queue] ?? []);
        }
        
        public function delete(string $queue): bool {
            unset($this->queues[$queue]);
            return true;
        }
        
        public function ack(string $queue, string $id): bool {
            if (isset($this->processing[$queue][$id])) {
                unset($this->processing[$queue][$id]);
                return true;
            }
            return false;
        }
        
        public function reject(string $queue, string $id, bool $requeue = false): bool {
            if (isset($this->processing[$queue][$id])) {
                $job = $this->processing[$queue][$id];
                unset($this->processing[$queue][$id]);
                if ($requeue) {
                    array_unshift($this->queues[$queue], $job);
                }
                return true;
            }
            return false;
        }
    };
    
    // Push
    $result = $queue->push('emails', ['to' => 'user@example.com', 'subject' => 'Hello']);
    assert($result === true);
    assert($queue->size('emails') === 1);
    
    // Push more
    $queue->push('emails', ['to' => 'admin@example.com', 'subject' => 'Admin']);
    assert($queue->size('emails') === 2);
    
    // Peek
    $peeked = $queue->peek('emails', 0, 1);
    assert(count($peeked) === 1);
    assert($queue->size('emails') === 2); // Peek doesn't remove
    
    // Pop
    $job = $queue->pop('emails');
    assert($job !== null);
    assert($job['data']['to'] === 'user@example.com');
    assert($queue->size('emails') === 1);
    
    // Ack
    $result = $queue->ack('emails', $job['id']);
    assert($result === true);
    
    // Pop and reject with requeue
    $job2 = $queue->pop('emails');
    assert($job2 !== null);
    $result = $queue->reject('emails', $job2['id'], true);
    assert($result === true);
    assert($queue->size('emails') === 1); // Requeued
    
    // Pop empty queue
    $job3 = $queue->pop('empty_queue');
    assert($job3 === null);
    
    // Delete
    $result = $queue->delete('emails');
    assert($result === true);
    assert($queue->size('emails') === 0);
    
    echo "   ✓ Queue interface tests passed\n";
    $passed++;
} catch (\Throwable $e) {
    echo "   ✗ Failed: " . $e->getMessage() . "\n";
    $failed++;
}

echo "2. RedisQueue ACK and delayed jobs\n";
try {
    $redis = new class implements RedisInterface {
        private array $data = [];
        private array $zsets = [];
        private ?\Closure $releaseCallback = null;
        public function connect(string $host, int $port, float $timeout = 0): bool { return true; }
        public function disconnect(): void {}
        public function isConnected(): bool { return true; }
        public function setReleaseCallback(?\Closure $callback): void { $this->releaseCallback = $callback; }
        public function release(): void { $callback = $this->releaseCallback; $this->releaseCallback = null; if ($callback !== null) { $callback($this); } }
        public function get(string $key): mixed { return $this->data[$key] ?? null; }
        public function set(string $key, mixed $value, int $ttl = 0): bool { $this->data[$key] = $value; return true; }
        public function del(string ...$keys): int { $count = 0; foreach ($keys as $key) { if (isset($this->data[$key])) { unset($this->data[$key]); $count++; } } return $count; }
        public function exists(string $key): bool { return isset($this->data[$key]); }
        public function expire(string $key, int $ttl): bool { return true; }
        public function ttl(string $key): int { return -1; }
        public function hGet(string $key, string $field): mixed { return $this->data[$key][$field] ?? null; }
        public function hSet(string $key, string $field, mixed $value): bool { $this->data[$key][$field] = $value; return true; }
        public function hDel(string $key, string ...$fields): int { return 0; }
        public function hGetAll(string $key): array { return $this->data[$key] ?? []; }
        public function lPush(string $key, mixed ...$values): int { if (!isset($this->data[$key])) { $this->data[$key] = []; } array_unshift($this->data[$key], ...$values); return count($this->data[$key]); }
        public function rPush(string $key, mixed ...$values): int { if (!isset($this->data[$key])) { $this->data[$key] = []; } array_push($this->data[$key], ...$values); return count($this->data[$key]); }
        public function lPop(string $key): mixed { if (empty($this->data[$key])) { return false; } return array_shift($this->data[$key]); }
        public function rPop(string $key): mixed { if (empty($this->data[$key])) { return false; } return array_pop($this->data[$key]); }
        public function lLen(string $key): int { return count($this->data[$key] ?? []); }
        public function lRange(string $key, int $start, int $stop): array { $items = $this->data[$key] ?? []; return array_slice($items, $start, $stop < 0 ? null : $stop - $start + 1); }
        public function lRem(string $key, mixed $value, int $count = 0): int { $removed = 0; foreach ($this->data[$key] ?? [] as $index => $item) { if ($item === $value) { unset($this->data[$key][$index]); $removed++; if ($count > 0 && $removed >= $count) { break; } } } $this->data[$key] = array_values($this->data[$key] ?? []); return $removed; }
        public function rPopLPush(string $source, string $destination): mixed { $value = $this->rPop($source); if ($value !== false) { $this->rPush($destination, $value); } return $value; }
        public function zAdd(string $key, int|float $score, mixed $member): int { $existed = isset($this->zsets[$key][$member]); $this->zsets[$key][$member] = $score; return $existed ? 0 : 1; }
        public function zRangeByScore(string $key, string $min, string $max, array $options = []): array { $items = $this->zsets[$key] ?? []; asort($items); return array_slice(array_keys($items), $options['limit'][0] ?? 0, $options['limit'][1] ?? null); }
        public function zRem(string $key, mixed ...$members): int { $removed = 0; foreach ($members as $member) { if (isset($this->zsets[$key][$member])) { unset($this->zsets[$key][$member]); $removed++; } } return $removed; }
        public function sAdd(string $key, mixed ...$members): int { return 0; }
        public function sMembers(string $key): array { return []; }
        public function sRem(string $key, mixed ...$members): int { return 0; }
        public function incr(string $key): int { return $this->data[$key] = ($this->data[$key] ?? 0) + 1; }
        public function incrBy(string $key, int $increment): int { return $this->data[$key] = ($this->data[$key] ?? 0) + $increment; }
        public function decr(string $key): int { return $this->data[$key] = ($this->data[$key] ?? 0) - 1; }
        public function decrBy(string $key, int $decrement): int { return $this->data[$key] = ($this->data[$key] ?? 0) - $decrement; }
        public function pipeline(callable $callback): array { return []; }
        public function multi(): void {}
        public function exec(): array { return []; }
        public function discard(): void {}
    };

    $queue = new RedisQueue($redis, 'test:', 2, 1);
    assert($queue->push('jobs', ['n' => 1]) === true);
    assert($queue->size('jobs') === 1);
    assert($queue->peek('jobs', 0, 0) === []);

    $first = $queue->pop('jobs');
    assert($first['data']['n'] === 1);
    assert($queue->ack('jobs', $first['id']) === true);
    assert($queue->ack('jobs', $first['id']) === false);
    assert($queue->reject('jobs', 'missing') === false);

    assert($queue->push('jobs', ['n' => 3]) === true);
    $second = $queue->pop('jobs');
    assert($queue->reject('jobs', $second['id'], true) === true);
    assert($queue->size('jobs') === 0);
    sleep(1);
    $requeued = $queue->pop('jobs');
    assert($requeued !== null && $requeued['data']['n'] === 3);
    assert($requeued['attempts'] === 1);
    assert($queue->reject('jobs', $requeued['id'], true) === true);
    assert($queue->deadLetterSize('jobs') === 1);

    assert($queue->retryDeadLetter('jobs', $requeued['id']) === true);
    assert($queue->deadLetterSize('jobs') === 0);
    $recovered = $queue->pop('jobs');
    assert($recovered !== null && $recovered['data']['n'] === 3);
    assert($queue->ack('jobs', $recovered['id']) === true);

    assert($queue->push('jobs', ['n' => 2], 1) === true);
    assert($queue->size('jobs') === 0);
    sleep(1);
    $delayed = $queue->pop('jobs');
    assert($delayed['data']['n'] === 2);
    assert($queue->ack('jobs', $delayed['id']) === true);
    assert($queue->pop('jobs') === null);

    echo "   ✓ RedisQueue behavior tests passed\n";
    $passed++;
} catch (\Throwable $e) {
    echo "   ✗ Failed: " . $e->getMessage() . "\n";
    $failed++;
}

// Test 3: mail queue transport and processor
echo "3. Mail queue transport\n";
try {
    $memoryQueue = new class implements \BoxPHP\Queue\Queue\ReliableQueueInterface {
        public array $jobs = [];
        public array $processing = [];
        public array $dead = [];
        public int $maxAttempts = 2;
        public function push(string $queue, mixed $data, int $delay = 0): bool {
            $job = ['id' => 'job-' . count($this->jobs), 'data' => $data, 'attempts' => 0];
            $this->jobs[$queue][] = $job;
            return true;
        }
        public function pop(string $queue, int $timeout = 0): ?array {
            $job = array_shift($this->jobs[$queue]);
            if ($job === null) return null;
            $this->processing[$queue][$job['id']] = $job;
            return $job;
        }
        public function peek(string $queue, int $start = 0, int $count = 10): array { return array_slice($this->jobs[$queue] ?? [], $start, $count); }
        public function size(string $queue): int { return count($this->jobs[$queue] ?? []); }
        public function delete(string $queue): bool { unset($this->jobs[$queue]); return true; }
        public function ack(string $queue, string $id): bool { unset($this->processing[$queue][$id]); return true; }
        public function reject(string $queue, string $id, bool $requeue = false): bool { return $this->fail($queue, $id); }
        public function fail(string $queue, string $id, ?string $reason = null): bool {
            $job = $this->processing[$queue][$id] ?? null;
            if ($job === null) return false;
            unset($this->processing[$queue][$id]);
            $job['attempts']++;
            if ($job['attempts'] >= $this->maxAttempts) {
                $this->dead[$queue][] = $job;
            } else {
                $this->jobs[$queue][] = $job;
            }
            return true;
        }
        public function deadLetterSize(string $queue): int { return count($this->dead[$queue] ?? []); }
        public function retryDeadLetter(string $queue, string $id): bool {
            foreach ($this->dead[$queue] ?? [] as $index => $job) {
                if ($job['id'] !== $id) continue;
                unset($this->dead[$queue][$index]);
                $job['attempts'] = 0;
                $this->jobs[$queue][] = $job;
                return true;
            }
            return false;
        }
    };

    $transport = new \BoxPHP\Queue\Mail\QueueMailTransport($memoryQueue, 'mail');
    $mailer = new \BoxPHP\Core\Mail\Mailer($transport, 'no-reply@example.test', 'BoxPHP');
    $mailer->send('user@example.test', 'Reset', 'Use the secure link.');
    assert($memoryQueue->size('mail') === 1);

    $sent = [];
    $sink = new class($sent) implements \BoxPHP\Core\Mail\MailTransport {
        public function __construct(public array &$sent) {}
        public function send(\BoxPHP\Core\Mail\MailMessage $message): void { $this->sent[] = $message->subject; }
    };
    $processor = new \BoxPHP\Queue\Mail\MailQueueProcessor($memoryQueue, $sink, 'mail');
    assert($processor->process() === 1);
    assert($sent === ['Reset']);

    $mailer->send('fail@example.test', 'Fails', 'Body');
    $failingProcessor = new \BoxPHP\Queue\Mail\MailQueueProcessor(
        $memoryQueue,
        new class implements \BoxPHP\Core\Mail\MailTransport {
            public function send(\BoxPHP\Core\Mail\MailMessage $message): void { throw new \RuntimeException('SMTP unavailable'); }
        },
        'mail'
    );
    assert($failingProcessor->process() === 0);
    assert($memoryQueue->size('mail') === 1);
    assert($failingProcessor->process() === 0);
    assert($memoryQueue->deadLetterSize('mail') === 1);

    echo "   ✓ Mail queue tests passed\n";
    $passed++;
} catch (\Throwable $e) {
    echo "   ✗ Failed: " . $e->getMessage() . "\n";
    $failed++;
}

echo "\n=== Results: {$passed} passed, {$failed} failed ===\n";
exit($failed > 0 ? 1 : 0);
