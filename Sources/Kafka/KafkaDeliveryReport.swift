//===----------------------------------------------------------------------===//
//
// This source file is part of the swift-kafka-client open source project
//
// Copyright (c) 2022 Apple Inc. and the swift-kafka-client project authors
// Licensed under Apache License v2.0
//
// See LICENSE.txt for license information
// See CONTRIBUTORS.txt for the list of swift-kafka-client project authors
//
// SPDX-License-Identifier: Apache-2.0
//
//===----------------------------------------------------------------------===//

import Crdkafka

extension KafkaProducer {
    /// A delivery report for a message the producer sent to the Kafka cluster.
    public struct DeliveryReport: Sendable, Hashable {
        /// The outcome of a producer's attempt to deliver a message to the Kafka cluster.
        public enum Status: Sendable, Hashable {
            /// The Kafka cluster successfully acknowledged the message.
            case acknowledged(message: AcknowledgedMessage)
            /// The Kafka cluster failed to acknowledge the message and encountered an error.
            case failure(KafkaError)
        }

        /// Whether the Kafka cluster stored a message, as librdkafka's `rd_kafka_message_status()` reports it.
        ///
        /// A message that failed may still have been stored, for example when it timed out after the producer
        /// sent it to the broker, so ``Status/failure(_:)`` alone does not say whether the message is in the topic.
        public struct Persistence: Sendable, Hashable, CustomStringConvertible {
            private let rawValue: UInt8

            /// The producer never sent the message to the broker, or the broker refused it,
            /// so retrying it cannot duplicate it.
            public static let notPersisted = Self(rawValue: 0)
            /// The producer sent the message to the broker, but no acknowledgement arrived,
            /// so retrying it may duplicate it.
            public static let possiblyPersisted = Self(rawValue: 1)
            /// The broker acknowledged that it wrote the message; this is only certain with `acks=all`.
            public static let persisted = Self(rawValue: 2)

            /// A textual representation of the persistence status.
            public var description: String {
                switch self {
                case .notPersisted: "notPersisted"
                case .persisted: "persisted"
                default: "possiblyPersisted"
                }
            }

            private init(rawValue: UInt8) {
                self.rawValue = rawValue
            }

            internal init(_ status: rd_kafka_msg_status_t) {
                // A status this version does not know is not taken as proof that a retry cannot duplicate the message.
                switch status {
                case RD_KAFKA_MSG_STATUS_NOT_PERSISTED: self = .notPersisted
                case RD_KAFKA_MSG_STATUS_PERSISTED: self = .persisted
                default: self = .possiblyPersisted
                }
            }
        }

        /// The delivery status of the producer message.
        public var status: Status

        /// The unique identifier the producer assigned when sending the message to Kafka.
        ///
        /// ``KafkaProducer/send(_:)`` returns the same identifier, which correlates
        /// a sent message with a delivery report.
        public var id: MessageID

        /// Whether the Kafka cluster stored the message.
        public var persistence: Persistence

        internal init?(messagePointer: UnsafePointer<rd_kafka_message_t>?) {
            guard let messagePointer else {
                return nil
            }

            self.id = MessageID(rawValue: UInt(bitPattern: messagePointer.pointee._private))
            self.persistence = Persistence(rd_kafka_message_status(messagePointer))

            do {
                let message = try AcknowledgedMessage(messagePointer: messagePointer)
                self.status = .acknowledged(message: message)
            } catch {
                guard let error = error as? KafkaError else {
                    fatalError("Caught error that is not of type \(KafkaError.self)")
                }
                self.status = .failure(error)
            }
        }
    }
}
