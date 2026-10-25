from whoop_pipeline.errors import safe_location, safe_traceback


def _raise_with_secret():
    raise ValueError("SECRET-VALUE 72 bpm")


def test_safe_traceback_has_locations_but_no_message():
    try:
        _raise_with_secret()
    except ValueError as err:
        frames = safe_traceback(err)
        location = safe_location(err)
    assert any("_raise_with_secret" in f for f in frames)
    assert "_raise_with_secret" in location
    assert "SECRET" not in " ".join(frames) + location
