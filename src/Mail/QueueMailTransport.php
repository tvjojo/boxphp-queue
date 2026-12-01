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
use BoxPHP\Queue\Queue\QueueInterface;

final class QueueMailTransport implements MailTransport
{
    public function __construct(
        private QueueInterface $queue,
        private string $queueName = 'mail'
    ) {
        if (preg_match('/^[a-z0-9_.:-]{1,64}$/D', $this->queueName) !== 1) {
            throw new \InvalidArgumentException('Mail queue name is invalid');
        }
    }

    public function send(MailMessage $message): void
    {
        $queued = $this->queue->push($this->queueName, [
            'type' => 'mail.send',
            'to' => $message->to,
            'subject' => $message->subject,
            'text_body' => $message->textBody,
            'html_body' => $message->htmlBody,
            'reply_to' => $message->replyTo,
        ]);

        if (!$queued) {
            throw new \RuntimeException('Mail message could not be queued');
        }
    }
}
