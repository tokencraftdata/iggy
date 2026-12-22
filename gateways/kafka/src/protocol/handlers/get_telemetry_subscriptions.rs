// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! `GetTelemetrySubscriptions` (API key 71). The gateway subscribes to no metrics.

use bytes::Bytes;
use kafka_protocol::messages::{
    GetTelemetrySubscriptionsRequest, GetTelemetrySubscriptionsResponse,
};
use uuid::Uuid;

use crate::error::Result;
use crate::protocol::api::{API_KEY_GET_TELEMETRY_SUBSCRIPTIONS, ApiVersionRange, HandleOutcome};
use crate::protocol::bounds_guard::validate_get_telemetry_subscriptions_shape;
use crate::protocol::handlers::{decode_guarded, encode_message, handle_versioned_request};

pub(crate) const RANGE: ApiVersionRange = ApiVersionRange {
    api_key: API_KEY_GET_TELEMETRY_SUBSCRIPTIONS,
    min_version: 0,
    max_version: 0,
};

// With an empty subscription the Java client waits this long before asking again.
// Match Kafka's default client metrics interval.
const PUSH_INTERVAL_MS: i32 = 5 * 60 * 1_000;

pub(crate) fn handle(api_version: i16, body: Bytes) -> HandleOutcome {
    handle_versioned_request(
        API_KEY_GET_TELEMETRY_SUBSCRIPTIONS,
        api_version,
        body,
        |version, payload| {
            decode_guarded(version, payload, validate_get_telemetry_subscriptions_shape)
        },
        encode_subscription,
        encode_error_response,
        "GetTelemetrySubscriptions",
    )
}

fn encode_subscription(version: i16, request: &GetTelemetrySubscriptionsRequest) -> Result<Bytes> {
    // Kafka's Java client validates the id on renewals too.
    let client_instance_id = if request.client_instance_id.is_nil() {
        Uuid::new_v4()
    } else {
        request.client_instance_id
    };
    let response = GetTelemetrySubscriptionsResponse::default()
        .with_client_instance_id(client_instance_id)
        .with_push_interval_ms(PUSH_INTERVAL_MS);
    encode_message(&response, version, 64)
}

pub(crate) fn encode_error_response(version: i16, error_code: i16) -> Result<Bytes> {
    let response = GetTelemetrySubscriptionsResponse::default().with_error_code(error_code);
    encode_message(&response, version, 64)
}
