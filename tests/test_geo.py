import pytest

from geo_campaign.geo import haversine_m


def test_zero_distance():
    assert haversine_m(-17.8, 31.0, -17.8, 31.0) == 0


def test_one_degree_latitude_is_about_111km():
    assert haversine_m(0, 0, 1, 0) == pytest.approx(111_195, rel=0.001)


def test_symmetric():
    a, b = (-17.83, 31.05), (-17.77, 31.09)
    assert haversine_m(*a, *b) == pytest.approx(haversine_m(*b, *a))
