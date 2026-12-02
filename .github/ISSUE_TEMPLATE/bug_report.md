name: Bug report
description: Report a correctness, crash, or performance problem.
title: "[Bug] "
labels: ["bug"]
body:
  - type: textarea
    id: what-happened
    attributes:
      label: What happened?
      description: Include the command, the observed output, and the expected output.
    validations:
      required: true
  - type: textarea
    id: reproduce
    attributes:
      label: Steps to reproduce
      description: The smallest sequence that shows the problem.
    validations:
      required: true
  - type: textarea
    id: environment
    attributes:
      label: Environment
      description: raftkv version, Go version, OS, and cluster size.
    validations:
      required: true
  - type: textarea
    id: logs
    attributes:
      label: Logs and INFO output
      description: Paste the relevant log lines and INFO sections. Remove secrets.
  - type: checkboxes
    id: checks
    attributes:
      label: Checks
      options:
        - label: I searched the existing issues.
          required: true
        - label: This is not a security vulnerability. Security reports go to SECURITY.md.
          required: true
