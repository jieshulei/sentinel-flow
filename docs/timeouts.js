window.timeouts = {
  "before": {
    "blind": {
      "first": "timeout",
      "final": "delivered",
      "attempts": 2,
      "receipts": 1
    },
    "stop": {
      "first": "delivery_unknown",
      "final": "delivery_unknown",
      "attempts": 1,
      "receipts": 0
    },
    "deduplicate": {
      "first": "retry_wait",
      "final": "delivered",
      "attempts": 2,
      "receipts": 1
    }
  },
  "after": {
    "blind": {
      "first": "timeout",
      "final": "delivered",
      "attempts": 2,
      "receipts": 2
    },
    "stop": {
      "first": "delivery_unknown",
      "final": "delivery_unknown",
      "attempts": 1,
      "receipts": 1
    },
    "deduplicate": {
      "first": "retry_wait",
      "final": "delivered",
      "attempts": 2,
      "receipts": 1
    }
  }
}
