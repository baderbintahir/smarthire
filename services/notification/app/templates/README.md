# Email and in-app notification templates

One file per template, named `<CODE>.txt` (the code Notification's routing picks, see `app/domain/routing.py`).

```
Subject: <one line, may use {placeholders}>
<empty line>
<the body, plain text, may use {placeholders}>
```

`{placeholders}` are filled from the event (`job_title`, `to_stage`, `decision_message`, `reason`). A missing
value shows as `{name}` instead of failing the send. The same text is used for the email and the in-app
notification (subject = title). Templates are loaded when the service starts: edit, then restart `notification`.
Admins can list them: `GET /api/notifications/templates`.
