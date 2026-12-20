import pytest

from geo_campaign.demo_reset import TABLE_KEYS, reset_table


class FakeDynamo:
    def __init__(self, items, page_size=40, unprocessed_first=False):
        self.items = list(items)
        self.page_size = page_size
        self.unprocessed_first = unprocessed_first
        self.batches = []
        self._retry = {}

    def scan(
        self, TableName, ProjectionExpression, ExpressionAttributeNames, ExclusiveStartKey=None
    ):  # noqa: N803
        assert ExpressionAttributeNames == {"#k": "pk"}
        start = ExclusiveStartKey["i"] if ExclusiveStartKey else 0
        chunk = self.items[start : start + self.page_size]
        page = {"Items": [{"pk": {"S": i}} for i in chunk]}
        if start + self.page_size < len(self.items):
            page["LastEvaluatedKey"] = {"i": start + self.page_size}
        return page

    def batch_write_item(self, RequestItems):  # noqa: N803
        ((table, requests),) = RequestItems.items()
        assert len(requests) <= 25
        if self.unprocessed_first and not self._retry:
            self._retry[table] = True
            return {"UnprocessedItems": {table: requests[:1]}}
        self.batches.append(requests)
        return {}


def keys_deleted(client):
    return {r["DeleteRequest"]["Key"]["pk"]["S"] for batch in client.batches for r in batch}


def test_deletes_everything_across_pages_in_batches_of_25():
    items = [f"k{i}" for i in range(103)]
    client = FakeDynamo(items)
    assert reset_table(client, "t", "pk") == 103
    assert keys_deleted(client) == set(items)
    assert all(len(b) <= 25 for b in client.batches)


def test_retries_unprocessed_items():
    client = FakeDynamo(["a", "b", "c"], unprocessed_first=True)
    assert reset_table(client, "t", "pk") == 3
    assert "a" in keys_deleted(client)


def test_empty_table():
    assert reset_table(FakeDynamo([]), "t", "pk") == 0


def test_gives_up_if_items_stay_unprocessed():
    class Stuck(FakeDynamo):
        def batch_write_item(self, RequestItems):  # noqa: N803
            return {"UnprocessedItems": RequestItems}

    with pytest.raises(RuntimeError):
        reset_table(Stuck(["a"]), "t", "pk", max_retries=2)


def test_targets_only_the_two_demo_tables():
    assert TABLE_KEYS == {"flagged-customers": "pk", "offers": "offer_id"}
