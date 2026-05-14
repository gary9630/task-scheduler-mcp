from app.prompts import daily_review, plan_task


def test_daily_review_prompt_contains_date_timezone_and_instructions():
    text = daily_review("2026-05-14", "Asia/Taipei", ["pending", "failed"])
    assert "2026-05-14" in text
    assert "Asia/Taipei" in text
    assert "pending" in text
    assert "failed" in text
    assert "Do not cancel or modify tasks without confirmation." in text


def test_plan_task_prompt_asks_for_proposal_not_creation():
    text = plan_task("Review PR #123 tomorrow", "Asia/Taipei", None)
    assert "Review PR #123 tomorrow" in text
    assert "Do not create tasks yet." in text
