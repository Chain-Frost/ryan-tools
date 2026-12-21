# Multi-folder ZIP publication (#359)

## Current delivery status — 2026-12-20

**Status:** Complete — qualified archive scope.

**Next review:** — (bounded work complete; separate follow-ups remain in their owning records).

#375 formally merged through #387 at `3c97400c`; #359 closed and [main CI](https://github.com/Chain-Frost/ryan-tools/actions/runs/50569686631) passed. Retain native Windows 7-Zip/NTFS/SMB evidence in #375. A split set is not filesystem-atomic; retain operator recovery procedure.

The record below preserves the original implementation, testing and review history. Earlier statements such as “draft”, “no main merge”, planned review dates and then-current tasks are historical and superseded by this reconciliation; no new native test or release is asserted.

## Historical evidence (prior checkpoints)

Base: `575409ad2a3f0be69ebdd052b54b8fd4aeec2480`; accepted #310 foundation merged through #365.

The multi-folder wrapper delegates archive staging, publication claims and owned-file rollback to the existing archive helper. ZIP root paths, -tzip, -mx=5, -mmt=on, optional -bsp1, 5 GiB split limit and one-part .zip naming are retained. Physical aliases are collapsed by samefile; containment checks deliberately follow directory aliases. All numbered staged volumes must be canonical, contiguous, regular nonempty files within the limit. Windows staging inherits the share ACL; Windows rename and POSIX hard-link publication fail closed rather than streaming to a final name.

A split set is not filesystem-atomic. After abrupt termination, retain the .writing claim and any staged or final parts until the operator confirms no writer is active, inspects the set and runs 7-Zip integrity verification against the first volume. Move only independently verified incomplete/owned artifacts to a recovery directory; never remove unrelated volumes or sources. Rollback checks native identity before unlinking, including a publication interrupted immediately after rename/link. This protects cooperating writers and detected replacements; it is not a security sandbox against a process deliberately racing the identity check and unlink.

Validation required: focused Python 3.11 tests, Ruff, strict changed-file Pyright, installed wrapper and actual 7-Zip ZIP integrity on Windows mapped/UNC drives, including split and single-part output. Prior #310 ACL acceptance is retained but not treated as this ZIP acceptance. No native or CI result claimed here. RT2-A controls merge order.
