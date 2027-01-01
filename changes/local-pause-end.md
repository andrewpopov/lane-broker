---
bump: major
---
`lane pause` needs a reason and an end, with the rules, the words and the exit code 2 of `lane drain`: `lane pause "<why>" --expires <iso|duration>`, at most the `longest` length of kind `machine` in the hold settings (PKG-756). A pause whose end has passed stops no test, and a waiting ticket starts with no `lane resume`. A reason that is only `list`, `status`, `show`, `help`, `resume` or `clear` is refused, for `lane drain` too, and `--expires` takes days (`1d`) for both. `lane status --json` keeps `paused` as the reason and adds `pausedUntil`. `lane hold list` shows the pause's end and the overlays a person wrote in `config.d`. `lane resume` and the migration's own pause work as before; an old plain pause file still pauses until `lane resume`.

An older lane-broker reads the new file as a pause with no end: it pauses while the file exists, shows the whole line as the reason, and does not lift it at its end. That needs `lane resume`, as before, also after a rollback.

Breaking: `lane pause` without `--expires` is refused. Two agent_brain guides hold the old recipe, `knowledge/fleet-tool-versions.md` and `knowledge/lane-broker.md` ("Reinstalling under running lanes"): `trap 'lane resume' EXIT; lane pause 'upgrade'; npm i -g ...`. With this version the pause is refused and, because of the `;`, the install goes on without a pause. Change both to `lane pause 'upgrade' --expires 1h && trap 'lane resume' EXIT && npm i -g ...`. That line works on an older lane-broker too: it takes the extra words as part of the reason, pauses, and the trap resumes.
