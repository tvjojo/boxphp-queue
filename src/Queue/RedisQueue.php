<?php
/**
 * BoxPHP Framework
 *
 * Copyright 2026 BoxPHP
 * By tvjojo, asterhuang, 黄波涛; 5viv.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/**
 * RedisQueue Redis 队列
 */
namespace BoxPHP\Queue\Queue;

use BoxPHP\Redis\Redis\RedisInterface;

class RedisQueue implements ReliableQueueInterface
{
    protected RedisInterface $redis;
    protected string $prefix;
    protected int $maxAttempts;
    protected int $baseBackoffSeconds;

    public function __construct(
        RedisInterface $redis,
        string $prefix = 'queue:',
        int $maxAttempts = 3,
        int $baseBackoffSeconds = 5
    ) {
        if ($maxAttempts < 1 || $maxAttempts > 100) {
            throw new \InvalidArgumentException('Queue max attempts must be between 1 and 100');
        }
        if ($baseBackoffSeconds < 1 || $baseBackoffSeconds > 3600) {
            throw new \InvalidArgumentException('Queue backoff must be between 1 and 3600 seconds');
        }

        $this->redis = $redis;
        $this->prefix = $prefix;
        $this->maxAttempts = $maxAttempts;
        $this->baseBackoffSeconds = $baseBackoffSeconds;
    }

    public function push(string $queue, mixed $data, int $delay = 0): bool
    {
        if ($delay < 0) {
            throw new \InvalidArgumentException('Queue delay cannot be negative');
        }

        $payload = json_encode([
            'id' => bin2hex(random_bytes(16)),
            'data' => $data,
            'attempts' => 0,
            'created_at' => time(),
            'ready_at' => time() + $delay,
        ], JSON_UNESCAPED_UNICODE | JSON_THROW_ON_ERROR);

        if ($delay > 0) {
            return $this->redis->zAdd($this->delayedKey($queue), time() + $delay, $payload) > 0;
        }

        return $this->redis->rPush($this->queueKey($queue), $payload) > 0;
    }

    public function pop(string $queue, int $timeout = 0): ?array
    {
        $this->processDelayed($queue);
        $deadline = microtime(true) + max(0, $timeout);

        do {
            $item = $this->redis->rPopLPush($this->queueKey($queue), $this->processingKey($queue));
            if ($item !== false && $item !== null) {
                $job = json_decode((string)$item, true, 512, JSON_THROW_ON_ERROR);
                if (!is_array($job) || !isset($job['id'])) {
                    throw new \RuntimeException('Invalid queue payload moved to processing');
                }
                $job['queue'] = $queue;
                $job['attempts'] = (int)($job['attempts'] ?? 0);
                return $job;
            }

            if ($timeout <= 0 || microtime(true) >= $deadline) {
                return null;
            }
            usleep(10000);
        } while (true);
    }

    public function peek(string $queue, int $start = 0, int $count = 10): array
    {
        if ($count <= 0) {
            return [];
        }
        $items = $this->redis->lRange($this->queueKey($queue), $start, $start + $count - 1);
        $jobs = [];
        foreach ($items as $item) {
            $job = json_decode((string)$item, true);
            if (is_array($job)) {
                $jobs[] = $job;
            }
        }
        return $jobs;
    }

    public function size(string $queue): int
    {
        return $this->redis->lLen($this->queueKey($queue));
    }

    public function delete(string $queue): bool
    {
        return $this->redis->del(
            $this->queueKey($queue),
            $this->processingKey($queue),
            $this->delayedKey($queue),
            $this->deadLetterKey($queue)
        ) > 0;
    }

    public function ack(string $queue, string $id): bool
    {
        return $this->removeProcessing($queue, $id, false);
    }

    public function reject(string $queue, string $id, bool $requeue = false): bool
    {
        if (!$requeue) {
            return $this->removeProcessing($queue, $id, false);
        }

        return $this->fail($queue, $id);
    }

    public function fail(string $queue, string $id, ?string $reason = null): bool
    {
        foreach ($this->redis->lRange($this->processingKey($queue), 0, -1) as $payload) {
            $job = json_decode((string)$payload, true);
            if (!is_array($job) || ($job['id'] ?? null) !== $id) {
                continue;
            }
            if ($this->redis->lRem($this->processingKey($queue), $payload, 1) < 1) {
                return false;
            }

            $attempts = (int)($job['attempts'] ?? 0) + 1;
            $job['attempts'] = $attempts;
            $job['failed_at'] = time();
            if ($reason !== null && $reason !== '') {
                $job['failure_reason'] = substr($reason, 0, 1000);
            }

            $encoded = json_encode($job, JSON_UNESCAPED_UNICODE | JSON_THROW_ON_ERROR);
            if ($attempts >= $this->maxAttempts) {
                $this->redis->rPush($this->deadLetterKey($queue), $encoded);
                return true;
            }

            $backoff = $this->baseBackoffSeconds * (2 ** ($attempts - 1));
            $readyAt = time() + min($backoff, 3600);
            $job['ready_at'] = $readyAt;
            $this->redis->zAdd($this->delayedKey($queue), $readyAt, json_encode($job, JSON_UNESCAPED_UNICODE | JSON_THROW_ON_ERROR));
            return true;
        }

        return false;
    }

    public function deadLetterSize(string $queue): int
    {
        return $this->redis->lLen($this->deadLetterKey($queue));
    }

    public function retryDeadLetter(string $queue, string $id): bool
    {
        foreach ($this->redis->lRange($this->deadLetterKey($queue), 0, -1) as $payload) {
            $job = json_decode((string)$payload, true);
            if (!is_array($job) || ($job['id'] ?? null) !== $id) {
                continue;
            }
            if ($this->redis->lRem($this->deadLetterKey($queue), $payload, 1) < 1) {
                return false;
            }

            $job['attempts'] = 0;
            $job['ready_at'] = time();
            unset($job['failed_at'], $job['failure_reason']);
            $this->redis->rPush(
                $this->queueKey($queue),
                json_encode($job, JSON_UNESCAPED_UNICODE | JSON_THROW_ON_ERROR)
            );
            return true;
        }

        return false;
    }

    protected function processDelayed(string $queue): void
    {
        $delayedKey = $this->delayedKey($queue);
        $items = $this->redis->zRangeByScore($delayedKey, '-inf', (string)time(), ['limit' => [0, 100]]);
        foreach ($items as $item) {
            if ($this->redis->zRem($delayedKey, $item) > 0) {
                $this->redis->rPush($this->queueKey($queue), $item);
            }
        }
    }

    protected function removeProcessing(string $queue, string $id, bool $requeue): bool
    {
        if ($requeue) {
            return $this->fail($queue, $id);
        }

        foreach ($this->redis->lRange($this->processingKey($queue), 0, -1) as $payload) {
            $job = json_decode((string)$payload, true);
            if (!is_array($job) || ($job['id'] ?? null) !== $id) {
                continue;
            }

            return $this->redis->lRem($this->processingKey($queue), $payload, 1) >= 1;
        }

        return false;
    }

    protected function queueKey(string $queue): string
    {
        return $this->prefix . $queue;
    }

    protected function processingKey(string $queue): string
    {
        return $this->queueKey($queue) . ':processing';
    }

    protected function delayedKey(string $queue): string
    {
        return $this->queueKey($queue) . ':delayed';
    }

    protected function deadLetterKey(string $queue): string
    {
        return $this->queueKey($queue) . ':dead';
    }
}
