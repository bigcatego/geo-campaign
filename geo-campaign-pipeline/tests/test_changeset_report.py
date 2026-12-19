from geo_campaign.changeset_report import to_markdown


def change(action, logical_id, rtype, replacement=None):
    rc = {"Action": action, "LogicalResourceId": logical_id, "ResourceType": rtype}
    if replacement:
        rc["Replacement"] = replacement
    return {"Type": "Resource", "ResourceChange": rc}


def test_empty_change_set():
    assert "No infrastructure changes" in to_markdown({"Changes": []})


def test_table_lists_each_change():
    md = to_markdown(
        {
            "StackName": "geo-campaign-dev",
            "Changes": [
                change("Add", "CostBudget", "AWS::Budgets::Budget"),
                change("Modify", "DataKey", "AWS::KMS::Key", "False"),
            ],
        }
    )
    assert "**2** resource(s) in `geo-campaign-dev`" in md
    assert "| `CostBudget` | AWS::Budgets::Budget |" in md
    assert "Review carefully" not in md


def test_removals_and_replacements_are_called_out():
    md = to_markdown(
        {
            "Changes": [
                change("Remove", "OldTopic", "AWS::SNS::Topic"),
                change("Modify", "EventStream", "AWS::Kinesis::Stream", "True"),
            ]
        }
    )
    assert "will be deleted: `OldTopic`" in md
    assert "will be replaced" in md and "`EventStream`" in md
