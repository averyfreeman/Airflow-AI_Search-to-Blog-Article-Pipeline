from prompt_policy import MODEL_ID, REASONING_EFFORT, TONE_INSTRUCTION, WRITING_TONE, with_tone


def test_model_policy_and_exact_tone_are_shared() -> None:
    prompt = with_tone("Rewrite this article.")
    assert MODEL_ID == "gpt-6-luna"
    assert REASONING_EFFORT == "max"
    assert "casual" in WRITING_TONE.lower()
    assert "colloquial" in WRITING_TONE.lower()
    assert "humor" in WRITING_TONE.lower()
    assert "as human as possible" in WRITING_TONE.lower()
    assert TONE_INSTRUCTION in prompt
    assert with_tone(prompt) == prompt


