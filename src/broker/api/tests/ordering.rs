use super::*;

#[tokio::test]
async fn queue_ordering_across_http_batches_and_consumers() {
    let directory = tempfile::tempdir().unwrap();
    let broker = HttpBroker::start(&directory.path().join("spool.db")).await;
    broker.namespace("demo").await;
    broker.queue("demo", "jobs").await;
    let mut request = valid_publish();
    request["orderingKey"] = json!("A");
    request["deduplicationKey"] = json!("first");
    let first = ok_json(
        broker.post(DEMO_PUBLISH, request.clone()).await,
        StatusCode::CREATED,
    )
    .await;
    let replay = ok_json(
        broker.post(DEMO_PUBLISH, request.clone()).await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(first["messageId"], replay["messageId"]);
    request["orderingKey"] = json!("B");
    assert_api_error(
        broker.post(DEMO_PUBLISH, request).await,
        StatusCode::CONFLICT,
        "deduplication_conflict",
    )
    .await;
    let mut ids = Vec::new();
    for key in [Some("A"), Some("B"), None, None] {
        let mut publish = valid_publish();
        if let Some(key) = key {
            publish["orderingKey"] = json!(key);
        }
        ids.push(
            ok_json(
                broker.post(DEMO_PUBLISH, publish).await,
                StatusCode::CREATED,
            )
            .await["messageId"]
                .clone(),
        );
    }
    let mut query = queue_query();
    query["limit"] = json!(10);
    let (one, two) = tokio::join!(
        broker.post(DEMO_RECEIVE, query.clone()),
        broker.post(DEMO_RECEIVE, query)
    );
    let a = ok_json(one, StatusCode::OK).await;
    let b = ok_json(two, StatusCode::OK).await;
    let items = a["deliveries"]
        .as_array()
        .unwrap()
        .iter()
        .chain(b["deliveries"].as_array().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        items
            .iter()
            .map(|d| &d["message"]["messageId"])
            .collect::<Vec<_>>(),
        [&first["messageId"], &ids[1], &ids[2], &ids[3]]
    );
    assert_eq!(items[0]["message"]["orderingKey"], "A");
    assert_eq!(items[1]["message"]["orderingKey"], "B");
    assert!(items[2]["message"].get("orderingKey").is_none());
    let path = settlement_path("demo", items[0]["deliveryId"].as_str().unwrap(), "complete");
    let mut poll = queue_query();
    poll["waitMs"] = json!(5000);
    let (next, ack) = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        tokio::join!(broker.post(DEMO_RECEIVE, poll), async {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            broker
                .post(&path, json!({"leaseToken":items[0]["lease"]["token"]}))
                .await
        })
    })
    .await
    .unwrap();
    assert_eq!(ack.status(), StatusCode::NO_CONTENT);
    let next = ok_json(next, StatusCode::OK).await;
    assert_eq!(next["deliveries"][0]["message"]["messageId"], ids[0]);
    broker.stop().await;
}

#[tokio::test]
async fn subscriptions_order_only_their_own_matching_deliveries() {
    let directory = tempfile::tempdir().unwrap();
    let broker = HttpBroker::start(&directory.path().join("spool.db")).await;
    broker.namespace("demo").await;
    broker.queue("demo", "jobs").await;
    let topics = "/v1/namespaces/demo/topics";
    assert_eq!(
        broker.post(topics, json!({"name":"jobs"})).await.status(),
        StatusCode::CREATED
    );
    for (name, filter) in [("audit", "jobs.*"), ("mail", "jobs.ready")] {
        let response = broker
            .post(
                &format!("{topics}/jobs/subscriptions"),
                json!({"name":name, "filters":[filter]}),
            )
            .await;
        assert_eq!(response.status(), StatusCode::CREATED);
    }

    let mut ids = Vec::new();
    for (kind, subject, key, count) in [
        ("topic", "jobs.requested", "A", 1),
        ("topic", "jobs.ready", "A", 2),
        ("topic", "jobs.ready", "A", 2),
        ("topic", "jobs.ready", "B", 2),
        ("queue", "jobs.ready", "A", 1),
    ] {
        let mut request = valid_publish();
        request["target"] = json!({"kind":kind,"name":"jobs"});
        request["subject"] = json!(subject);
        request["orderingKey"] = json!(key);
        let receipt = ok_json(
            broker.post(DEMO_PUBLISH, request).await,
            StatusCode::CREATED,
        )
        .await;
        assert_eq!(receipt["deliveryCount"], count);
        ids.push(receipt["messageId"].clone());
    }
    let query = |name| json!({"target":{"kind":"subscription","topic":"jobs","subscription":name},"limit":10});
    let audit = ok_json(
        broker.post(DEMO_RECEIVE, query("audit")).await,
        StatusCode::OK,
    )
    .await;
    let mail = ok_json(
        broker.post(DEMO_RECEIVE, query("mail")).await,
        StatusCode::OK,
    )
    .await;
    let queue = ok_json(
        broker.post(DEMO_RECEIVE, queue_query()).await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(queue["deliveries"][0]["message"]["messageId"], ids[4]);
    for (response, first) in [(&audit, &ids[0]), (&mail, &ids[1])] {
        let items = response["deliveries"].as_array().unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(&items[0]["message"]["messageId"], first);
        assert_eq!(items[0]["message"]["orderingKey"], "A");
        assert_eq!(items[1]["message"]["messageId"], ids[3]);
    }

    let head = &mail["deliveries"][0];
    let path = settlement_path("demo", head["deliveryId"].as_str().unwrap(), "complete");
    let ack = broker
        .post(&path, json!({"leaseToken":head["lease"]["token"]}))
        .await;
    assert_eq!(ack.status(), StatusCode::NO_CONTENT);
    let mail = ok_json(
        broker.post(DEMO_RECEIVE, query("mail")).await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(mail["deliveries"][0]["message"]["messageId"], ids[2]);
    let audit = ok_json(
        broker.post(DEMO_RECEIVE, query("audit")).await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(audit["deliveries"], json!([]));
    broker.stop().await;
}

#[test]
fn ordering_keys_are_bounded_on_queues_and_topics() {
    let mut request = valid_publish();
    for kind in ["queue", "topic"] {
        request["target"]["kind"] = json!(kind);
        for invalid in ["", "a b", "a\nb", "ä", &"x".repeat(129)] {
            request["orderingKey"] = json!(invalid);
            assert!(publish_message(request.clone()).is_err());
        }
        request["orderingKey"] = json!("x".repeat(128));
        assert!(publish_message(request.clone()).is_ok());
    }
}
