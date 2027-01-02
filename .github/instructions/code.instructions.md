# Code Style Instructions

## Imports

- All imports must be at the top of the file, never inside functions or methods.
  The only exception is a library that takes a lot of memory and that most
  processes never use, such as `kubernetes_asyncio`: import it in the function
  that needs it, with a comment giving the reason and the memory it takes.

## Docstrings and documentation

- Do not add mkdocstrings cross-reference links (`[Name][dotted.path]`) in
  docstrings unless the target is rendered on a page under `docs/reference/`.
  The docs build runs in strict mode and fails on unresolved references.
- After changing docstrings or anything under `docs/`, run `make docs` to
  verify the strict build passes.

## Prose style

- Never use em dashes (`—`), en dashes (`–`) as sentence punctuation, or `--`
  in the main text body. This means the rendered prose a reader sees: all
  Markdown body text, docstrings, the README, release notes, code comments,
  and commit/PR text. Use a comma, colon, semicolon, or parentheses, or split
  the sentence into two. Ordinary hyphens in compound words (`CPU-bound`,
  `async-native`) are correct and stay, and non-prose such as HTML attribute
  values (for example an image `alt`) is out of scope.

## Commit messages

- A commit message is a single line, its first word capitalised: no body and
  no trailers. Anything that needs explaining goes in the docs, not the
  commit message.
- Even when the developer has asked for a commit, show them the commit message
  and wait for their approval before committing.
