name: Feature request
description: Propose a change that is not a bug.
title: "[Feature] "
labels: ["enhancement"]
body:
  - type: textarea
    id: problem
    attributes:
      label: Problem
      description: What are you trying to do, and why does the current design make it hard?
    validations:
      required: true
  - type: textarea
    id: proposal
    attributes:
      label: Proposed change
      description: The behavior you want, and the API or command shape if you have one.
    validations:
      required: true
  - type: textarea
    id: alternatives
    attributes:
      label: Alternatives considered
      description: What else you tried or rejected, and why.
  - type: textarea
    id: scope
    attributes:
      label: Scope and compatibility
      description: Does this change the wire format, the RESP surface, or the durability guarantees?
