# Capture regression examples from a session turn

Agent developers can preserve an observed failure and its corrected result in a named dataset. The example should be reproducible without copying other turns, tool results, or attachments.

The owner-scoped examples API stores the confirmed input and expected result under a dataset name. Each write checks the source event against the authenticated principal inside the insert. A stable event link resolves its current session location. Reads project only those fields and the source completeness and omitted categories. The draft query uses stored request facts to select only new user text blocks in entry order. One lookahead row establishes whether another page exists. The migration adds an examples table and leaves captured events immutable.

## Integration and verification

Deploy the matching service API before the web client. Both deployments use the same contract. Verify with a two-turn session by editing the second input, supplying the correction, saving it, reopening the dataset and following its source. Check incomplete capture, field boundaries and ownership.

Companion designs: [abyss-dashboard](https://github.com/lexmount/abyss-dashboard/blob/task/capture-eval-examples/docs/capture-eval-examples.md), [abyss-services](https://github.com/lexmount/abyss-services/blob/task/capture-eval-examples/docs/capture-eval-examples.md), [abyss-frontend](https://github.com/lexmount/abyss-frontend/blob/task/capture-eval-examples/docs/capture-eval-examples.md). The PR links the validation report and retained preview.
