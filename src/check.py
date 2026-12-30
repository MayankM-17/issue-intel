import json, sqlite3
import pandas as pd

db = sqlite3.connect("data/github.db")
rows = db.execute("SELECT repo, is_pr, raw FROM issues")

df = pd.DataFrame(
    {"repo": repo, "type": "PR" if is_pr else "issue",
     "state": j["state"], "reason": j.get("state_reason"),
     "no_labels": not j["labels"], "no_assignee": not j["assignees"]}
    for repo, is_pr, raw in rows for j in [json.loads(raw)]
)

print("Total:", len(df))
print(pd.crosstab(df.repo, df.type, margins=True))

issues = df[df.type == "issue"]
print(issues.state.value_counts(normalize=True))
print(issues.reason.value_counts(dropna=False))
print(issues[["no_labels", "no_assignee"]].mean())