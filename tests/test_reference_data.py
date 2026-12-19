from geo_campaign.reference_data import FILES, generate, write_csvs


def test_counts_and_unique_ids():
    data = generate(n_customers=200, n_towers=30, seed=1)
    assert len(data["customers"]) == 200
    assert len(data["towers"]) == 30
    assert len({c["customer_id"] for c in data["customers"]}) == 200


def test_every_store_has_at_least_two_towers_in_zone():
    data = generate(seed=7)
    for store in data["stores"]:
        linked = [z for z in data["tower_zones"] if z["store_id"] == store["store_id"]]
        assert len(linked) >= 2


def test_zone_distances_within_store_radius():
    data = generate(seed=3)
    radius = {s["store_id"]: s["radius_m"] for s in data["stores"]}
    assert all(z["distance_m"] <= radius[z["store_id"]] for z in data["tower_zones"])


def test_deterministic_for_same_seed():
    assert generate(seed=5) == generate(seed=5)
    assert generate(seed=5) != generate(seed=6)


def test_no_raw_phone_numbers():
    assert "msisdn" not in generate()["customers"][0]


def test_write_csvs(tmp_path):
    paths = write_csvs(tmp_path, generate(n_customers=10))
    assert {p.stem for p in paths} == set(FILES)
    assert all(p.read_text().startswith(",".join(FILES[p.stem])) for p in paths)
