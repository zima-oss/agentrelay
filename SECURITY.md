# Security

agentrelay runs tool calls for AI agents, and untrusted code in a sandbox (Docker locally,
Fargate on AWS). A way to escape that sandbox, reach the network or AWS from it, read or change
another caller's tasks, or make the service spend money it should not is a security problem.

## Reporting

Report privately through GitHub: on this repository's **Security** tab, choose **Report a
vulnerability**. Please do not open a public issue for it.

## Supported versions

Only the newest release gets fixes.
