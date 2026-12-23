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

//! Client telemetry through the compiled Kafka gateway and a real Iggy server.
#![expect(
    clippy::expect_used,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    clippy::panic,
    clippy::shadow_unrelated,
    clippy::unwrap_used,
    unused_results,
    reason = "test code stops at the first broken assumption, discards the results that it \
              does not assert on and reuses names from one step to the next"
)]

use std::net::SocketAddr;

use kafka_protocol::messages::{
    GetTelemetrySubscriptionsRequest, GetTelemetrySubscriptionsResponse,
};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use uuid::Uuid;

use iggy_gateway_kafka::protocol::api::{
    API_KEY_GET_TELEMETRY_SUBSCRIPTIONS, ERROR_INVALID_REQUEST, ERROR_NONE,
};
use iggy_kafka_wire::codec::decode_exhaustive;

#[path = "common/codec.rs"]
mod codec;
#[path = "common/gateway_process.rs"]
mod gateway_process;
#[path = "common/iggy_server.rs"]
mod iggy_server;
#[path = "common/tcp.rs"]
mod tcp;
#[path = "common/wire.rs"]
mod wire;

use gateway_process::TestGateway;
use iggy_server::TestServer;

#[tokio::test]
async fn given_one_connection_when_pipelining_telemetry_should_isolate_each_request() {
    let data_dir = tempfile::tempdir().expect("server data");
    let server = TestServer::spawn(data_dir.path()).await;
    let gateway = TestGateway::spawn(&server).await;
    let mut stream = TcpStream::connect(&gateway.address).await.expect("connect");

    // Keep the Kafka client name fixed. Only the UUID in each request determines the ID.
    let frame = |correlation_id, body: &[u8]| {
        tcp::build_request_frame(
            API_KEY_GET_TELEMETRY_SUBSCRIPTIONS,
            0,
            correlation_id,
            Some("shared-client"),
            body,
        )
    };
    let initial = wire::encode(&GetTelemetrySubscriptionsRequest::default(), 0);
    let existing = Uuid::from_u128(1 << 127);
    let renewal = GetTelemetrySubscriptionsRequest::default().with_client_instance_id(existing);
    let pipeline = tcp::concat_frames(&[
        frame(41, &initial),
        frame(12, existing.as_bytes()), // missing tag count
        frame(73, &wire::encode(&renewal, 0)),
        frame(24, &initial),
    ]);
    stream.write_all(&pipeline).await.expect("write pipeline");

    let first = read_subscription(&mut stream, 41).await;
    assert_eq!(first.error_code, ERROR_NONE);
    assert!(!first.client_instance_id.is_nil());
    assert_ne!(first.client_instance_id, existing);
    let invalid = read_subscription(&mut stream, 12).await;
    assert_eq!(
        invalid,
        GetTelemetrySubscriptionsResponse::default().with_error_code(ERROR_INVALID_REQUEST)
    );
    let renewed = read_subscription(&mut stream, 73).await;
    assert_eq!(renewed.error_code, ERROR_NONE);
    assert_eq!(renewed.client_instance_id, existing);
    let last = read_subscription(&mut stream, 24).await;
    assert_eq!(last.error_code, ERROR_NONE);
    assert!(!last.client_instance_id.is_nil());
    assert_ne!(last.client_instance_id, first.client_instance_id);
    assert_ne!(last.client_instance_id, existing);
}

async fn read_subscription(
    stream: &mut TcpStream,
    expected: i32,
) -> GetTelemetrySubscriptionsResponse {
    let payload = tcp::read_response_frame(stream, 8 * 1024 * 1024).await;
    let (correlation_id, body) =
        tcp::parse_response_payload(API_KEY_GET_TELEMETRY_SUBSCRIPTIONS, 0, payload);
    assert_eq!(correlation_id, expected);
    decode_exhaustive(0, body).expect("complete subscription response")
}

#[tokio::test]
async fn given_concurrent_clients_when_the_gateway_restarts_should_renew_their_own_ids() {
    let data_dir = tempfile::tempdir().expect("server data");
    let server = TestServer::spawn(data_dir.path()).await;
    let gateway = TestGateway::spawn(&server).await;
    let addr = gateway.address.parse().expect("gateway address");

    let (first, second) = tokio::join!(
        subscribe(addr, 1, Uuid::nil()),
        subscribe(addr, 2, Uuid::nil()),
    );
    assert_ne!(first.client_instance_id, second.client_instance_id);
    drop(gateway);

    // Reverse the order on a fresh gateway. Only the request supplies the identity.
    let replacement = TestGateway::spawn(&server).await;
    let addr = replacement.address.parse().expect("replacement address");
    let (renewed_second, renewed_first, new_client) = tokio::join!(
        subscribe(addr, 3, second.client_instance_id),
        subscribe(addr, 4, first.client_instance_id),
        subscribe(addr, 5, Uuid::nil()),
    );
    assert_eq!(renewed_first, first);
    assert_eq!(renewed_second, second);
    assert_ne!(new_client.client_instance_id, first.client_instance_id);
    assert_ne!(new_client.client_instance_id, second.client_instance_id);
}

async fn subscribe(
    addr: SocketAddr,
    correlation_id: i32,
    id: Uuid,
) -> GetTelemetrySubscriptionsResponse {
    let request = GetTelemetrySubscriptionsRequest::default().with_client_instance_id(id);
    let (echoed, body) = tcp::round_trip(
        addr,
        API_KEY_GET_TELEMETRY_SUBSCRIPTIONS,
        0,
        correlation_id,
        &wire::encode(&request, 0),
    )
    .await;
    assert_eq!(echoed, correlation_id);
    let response: GetTelemetrySubscriptionsResponse =
        decode_exhaustive(0, body).expect("complete subscription response");
    assert_eq!(response.error_code, ERROR_NONE);
    assert!(!response.client_instance_id.is_nil());
    response
}
