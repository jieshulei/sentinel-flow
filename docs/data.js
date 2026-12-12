window.ledger = {
  "input_events": [
    {
      "seq": 1,
      "job": "document-index",
      "slot": "2026-01-01T09:59:00.000000Z",
      "observed_at": "2026-01-01T09:59:02.000000Z",
      "kind": "report",
      "indexed": 120,
      "fingerprint": "5aaeea21ec258e7b7223cfbe26d2ac49536edb5d2c527dac505aabdd6520a220",
      "source_seq": null
    },
    {
      "seq": 2,
      "job": "document-index",
      "slot": "2026-01-01T10:00:00.000000Z",
      "observed_at": "2026-01-01T10:00:30.000000Z",
      "kind": "report",
      "indexed": 124,
      "fingerprint": "e608c5c00c752d1c624eb0a483bb7dd22a61cd734594c65a06a64cb332f14c99",
      "source_seq": null
    },
    {
      "seq": 3,
      "job": "document-index",
      "slot": "2026-01-01T10:00:00.000000Z",
      "observed_at": "2026-01-01T10:00:40.000000Z",
      "kind": "repair",
      "indexed": 124,
      "fingerprint": "e608c5c00c752d1c624eb0a483bb7dd22a61cd734594c65a06a64cb332f14c99",
      "source_seq": 2
    },
    {
      "seq": 4,
      "job": "document-index",
      "slot": "2026-01-01T10:01:00.000000Z",
      "observed_at": "2026-01-01T10:01:02.000000Z",
      "kind": "report",
      "indexed": 130,
      "fingerprint": "554fed29906a292b78a810e832854afe1fd1848ca1e2f110b26898cd47d12e79",
      "source_seq": null
    },
    {
      "seq": 5,
      "job": "document-index",
      "slot": "2026-01-01T10:03:00.000000Z",
      "observed_at": "2026-01-01T10:03:11.000000Z",
      "kind": "report",
      "indexed": 142,
      "fingerprint": "ee3f118fe29f6da0984b46312aa6c98d45426d73326964db8b7bc7abfeb1725b",
      "source_seq": null
    },
    {
      "seq": 6,
      "job": "document-index",
      "slot": "2026-01-01T10:03:00.000000Z",
      "observed_at": "2026-01-01T10:03:12.000000Z",
      "kind": "repair",
      "indexed": 142,
      "fingerprint": "ee3f118fe29f6da0984b46312aa6c98d45426d73326964db8b7bc7abfeb1725b",
      "source_seq": 5
    }
  ],
  "first_decisions": [
    {
      "job": "document-index",
      "slot": "2026-01-01T10:00:00.000000Z",
      "cutoff": "2026-01-01T10:00:10.000000Z",
      "decided_at": "2026-01-01T10:00:10.000000Z",
      "status": "unknown",
      "reason": "missing_report",
      "report_seq": null,
      "baseline_seq": 1,
      "indexed": null,
      "delta": null
    },
    {
      "job": "document-index",
      "slot": "2026-01-01T10:01:00.000000Z",
      "cutoff": "2026-01-01T10:01:10.000000Z",
      "decided_at": "2026-01-01T10:01:10.000000Z",
      "status": "healthy",
      "reason": "reports_available",
      "report_seq": 4,
      "baseline_seq": 3,
      "indexed": 130,
      "delta": 6
    },
    {
      "job": "document-index",
      "slot": "2026-01-01T10:02:00.000000Z",
      "cutoff": "2026-01-01T10:02:10.000000Z",
      "decided_at": "2026-01-01T10:02:10.000000Z",
      "status": "unknown",
      "reason": "missing_report",
      "report_seq": null,
      "baseline_seq": 4,
      "indexed": null,
      "delta": null
    },
    {
      "job": "document-index",
      "slot": "2026-01-01T10:03:00.000000Z",
      "cutoff": "2026-01-01T10:03:10.000000Z",
      "decided_at": "2026-01-01T10:03:10.000000Z",
      "status": "unknown",
      "reason": "missing_report",
      "report_seq": null,
      "baseline_seq": null,
      "indexed": null,
      "delta": null
    }
  ],
  "worker_takeovers": [
    {
      "generation": 1,
      "owner": "worker-a",
      "acquired_at": "2026-01-01T10:00:10.000000Z"
    },
    {
      "generation": 2,
      "owner": "worker-b",
      "acquired_at": "2026-01-01T10:00:20.000000Z"
    },
    {
      "generation": 3,
      "owner": "worker-c",
      "acquired_at": "2026-01-01T10:02:10.000000Z"
    },
    {
      "generation": 4,
      "owner": "worker-d",
      "acquired_at": "2026-01-01T10:02:20.000000Z"
    },
    {
      "generation": 5,
      "owner": "worker-e",
      "acquired_at": "2026-01-01T10:03:10.000000Z"
    },
    {
      "generation": 6,
      "owner": "worker-f",
      "acquired_at": "2026-01-01T10:03:20.000000Z"
    }
  ],
  "outbox": [
    {
      "key": "8a027d8ef1c9370d4c7e35f11ade2085f112b441c8f29df0d26a0fc17292fa65",
      "job": "document-index",
      "slot": "2026-01-01T10:00:00.000000Z",
      "reason": "missing_report",
      "channel": "local_inbox",
      "status": "delivered",
      "attempt_count": 2,
      "superseded_by_repair": null,
      "superseded_at": null
    },
    {
      "key": "8665ebbcd09d089856307d793d5b8e6f441409131237b90e66ab6caae47c4964",
      "job": "document-index",
      "slot": "2026-01-01T10:02:00.000000Z",
      "reason": "missing_report",
      "channel": "one_shot_inbox",
      "status": "delivery_unknown",
      "attempt_count": 1,
      "superseded_by_repair": null,
      "superseded_at": null
    },
    {
      "key": "ddfe34c75a3f9e4727c3ec7fb14b7356794ede51ed36025988e1ea367102b383",
      "job": "document-index",
      "slot": "2026-01-01T10:03:00.000000Z",
      "reason": "missing_report",
      "channel": "local_inbox",
      "status": "superseded",
      "attempt_count": 0,
      "superseded_by_repair": 6,
      "superseded_at": "2026-01-01T10:03:20.000000Z"
    }
  ],
  "attempts": [
    {
      "alert_key": "8a027d8ef1c9370d4c7e35f11ade2085f112b441c8f29df0d26a0fc17292fa65",
      "number": 1,
      "worker": "worker-a",
      "started_at": "2026-01-01T10:00:10.000000Z",
      "finished_at": null,
      "outcome": "started",
      "receipt": null
    },
    {
      "alert_key": "8a027d8ef1c9370d4c7e35f11ade2085f112b441c8f29df0d26a0fc17292fa65",
      "number": 2,
      "worker": "worker-b",
      "started_at": "2026-01-01T10:00:20.000000Z",
      "finished_at": "2026-01-01T10:00:20.000000Z",
      "outcome": "delivered",
      "receipt": "1"
    },
    {
      "alert_key": "8665ebbcd09d089856307d793d5b8e6f441409131237b90e66ab6caae47c4964",
      "number": 1,
      "worker": "worker-c",
      "started_at": "2026-01-01T10:02:10.000000Z",
      "finished_at": null,
      "outcome": "ambiguous",
      "receipt": null
    }
  ],
  "simulated_receiver": [
    {
      "id": 1,
      "alert_key": "8a027d8ef1c9370d4c7e35f11ade2085f112b441c8f29df0d26a0fc17292fa65",
      "channel": "local_inbox",
      "received_at": "2026-01-01T10:00:10.000000Z",
      "idempotency_key": "8a027d8ef1c9370d4c7e35f11ade2085f112b441c8f29df0d26a0fc17292fa65"
    },
    {
      "id": 2,
      "alert_key": "8665ebbcd09d089856307d793d5b8e6f441409131237b90e66ab6caae47c4964",
      "channel": "one_shot_inbox",
      "received_at": "2026-01-01T10:02:10.000000Z",
      "idempotency_key": null
    }
  ]
}
