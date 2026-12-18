//===----------------------------------------------------------------------===//
//
// This source file is part of the swift-kafka-client open source project
//
// Copyright (c) 2026 Apple Inc. and the swift-kafka-client project authors
// Licensed under Apache License v2.0
//
// See LICENSE.txt for license information
// See CONTRIBUTORS.txt for the list of swift-kafka-client project authors
//
// SPDX-License-Identifier: Apache-2.0
//
//===----------------------------------------------------------------------===//

import Crdkafka
import Testing

@testable import Kafka

@Suite struct KafkaDeliveryReportTests {
    @Test(
        arguments: [
            (RD_KAFKA_MSG_STATUS_NOT_PERSISTED, KafkaProducer.DeliveryReport.Persistence.notPersisted),
            (RD_KAFKA_MSG_STATUS_POSSIBLY_PERSISTED, .possiblyPersisted),
            (RD_KAFKA_MSG_STATUS_PERSISTED, .persisted),
            (rd_kafka_msg_status_t(rawValue: 3), .possiblyPersisted),
        ]
    )
    func persistenceFromMessageStatus(
        status: rd_kafka_msg_status_t,
        expected: KafkaProducer.DeliveryReport.Persistence
    ) {
        #expect(KafkaProducer.DeliveryReport.Persistence(status) == expected)
    }
}
