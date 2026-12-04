# Instructions for coding agents

## Keep the diff small

Change only the code that the task needs.
Do not edit unrelated code that works, even if you would write it differently.
These edits make the pull request larger and harder to review.

Examples of changes to avoid:

- Removing a default value of a parameter when all the callers already pass it.
- Rewording comments or docstrings in files that the task does not change.
- Renaming variables or reordering imports outside the changed lines.

If you find a real problem outside the task, report it. Do not fix it in the same change.
