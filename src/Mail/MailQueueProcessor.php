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

namespace BoxPHP\Queue\Mail;

use BoxPHP\Core\Mail\MailMessage;
use BoxPHP\Core\Mail\MailTransport;
use BoxPHP\Queue\Queue\ReliableQueueInterface;

final class MailQueueProcessor
{
    public function __construct(
        private ReliableQueueInterface $queue,
        private MailTransport $transport,
        private string $queueName = 'mail'
    ) {
    }

    public function processOnce(int $timeout = 0): bool
    {
        $job = $this->queue->pop($this->queueName, $timeout);
        if ($job === null) {
            return false;
        }

        try {
            $data = $job['data'] ?? [];
            if (($data['type'] ?? null) !== 'mail.send') {
                throw new \InvalidArgumentException('Unsupported queue job');
            }

            $this->transport->send(new MailMessage(
                (string)($data['to'] ?? ''),
                (string)($data['subject'] ?? ''),
                (string)($data['text_body'] ?? ''),
                isset($data['html_body']) && is_string($data['html_body']) ? $data['html_body'] : null,
                (string)($data['reply_to'] ?? '')
            ));
            $this->queue->ack($this->queueName, (string)$job['id']);
            return true;
        } catch (\Throwable) {
            $this->queue->fail($this->queueName, (string)($job['id'] ?? ''));
            return false;
        }
    }

    public function process(int $maxJobs = 100, int $timeout = 0): int
    {
        $processed = 0;
        for ($index = 0; $index < $maxJobs; $index++) {
            if (!$this->processOnce($timeout)) {
                break;
            }
            $processed++;
        }
        return $processed;
    }
}
