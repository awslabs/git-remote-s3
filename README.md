# git-remote-s3

This library enables to use Amazon S3 as a git remote and LFS server.

It provides an implementation of a [git remote helper](https://git-scm.com/docs/gitremote-helpers) to use S3 as a serverless Git server.

It also provide an implementation of the [git-lfs custom transfer](https://github.com/git-lfs/git-lfs/blob/main/docs/custom-transfers.md) to enable pushing LFS managed files to the same S3 bucket used as remote.

## Table of Contents

- [Installation](#installation)
- [Prerequisites](#prerequisites)
- [Security](#security)
  - [Data encryption](#data-encryption)
  - [Client-side encryption](#client-side-encryption)
  - [Access control](#access-control)
- [Use S3 remotes](#use-s3-remotes)
  - [Create a new repo](#create-a-new-repo)
  - [Clone a repo](#clone-a-repo)
  - [Branches, etc.](#branches-etc)
  - [Using S3 remotes for submodules](#using-s3-remotes-for-submodules)
- [Repo as S3 Source for AWS CodePipeline](#repo-as-s3-source-for-aws-codepipeline)
  - [Archive file location](#archive-file-location)
  - [Example AWS CodePipeline source action config](#example-aws-codepipeline-source-action-config)
- [LFS](#lfs)
  - [Creating the repo and pushing](#creating-the-repo-and-pushing)
  - [Clone the repo](#clone-the-repo)
- [Notes about specific behaviors of Amazon S3 remotes](#notes-about-specific-behaviors-of-amazon-s3-remotes)
  - [Arbitrary Amazon S3 URIs](#arbitrary-amazon-s3-uris)
  - [Concurrent writes](#concurrent-writes)
- [Manage the Amazon S3 remote](#manage-the-amazon-s3-remote)
  - [Delete branches](#delete-branches)
  - [Protected branches](#protected-branches)
- [Under the hood](#under-the-hood)
  - [How S3 remote work](#how-s3-remote-work)
  - [How LFS work](#how-lfs-work)
  - [Debugging](#debugging)
- [Credits](#credits)

## Installation

`git-remote-s3` is a Python script and works with any Python version >= 3.9.

Run:

```
pip install git-remote-s3
```

## Prerequisites

Before you can use `git-remote-s3`, you must:

- Complete initial configuration:

  - Creating an AWS account
  - Configuring an IAM user or role

- Create an AWS S3 bucket (or have one already) in your AWS account.
- Attach a minimal policy to that user/role that allows the to the S3 bucket:

  ```json
  {
    "Version": "2012-10-17",
    "Statement": [
      {
        "Sid": "S3ObjectAccess",
        "Effect": "Allow",
        "Action": ["s3:PutObject", "s3:GetObject", "s3:DeleteObject"],
        "Resource": ["arn:aws:s3:::<BUCKET>/*"]
      },
      {
        "Sid": "S3ListAccess",
        "Effect": "Allow",
        "Action": ["s3:ListBucket"],
        "Resource": ["arn:aws:s3:::<BUCKET>"]
      }
    ]
  }
  ```

- Optional (but recommended) - use [SSE-KMS Bucket keys to encrypt the content of the bucket](https://docs.aws.amazon.com/AmazonS3/latest/userguide/bucket-key.html), ensure the user/role create previously has the permission to access and use the key.

```json
{
  "Sid": "KMSAccess",
  "Effect": "Allow",
  "Action": ["kms:Decrypt", "kms:GenerateDataKey"],
  "Resource": ["arn:aws:kms:<REGION>:<ACCOUNT>:key/<KEY_ID>"]
}
```

- Install Python and its package manager, pip, if they are not already installed. To download and install the latest version of Python, [visit the Python website](https://www.python.org/).
- Install Git on your Linux, macOS, Windows, or Unix computer.
- Install the latest version of the AWS CLI on your Linux, macOS, Windows, or Unix computer. You can find instructions [here](https://docs.aws.amazon.com/cli/latest/userguide/installing.html).

## Security

### Data encryption

All data is encrypted at rest and in transit by default. To add an additional layer of security you can use customer managed KMS keys to encrypt the data at rest on the S3 bucket. We recommend to use [Bucket keys](https://docs.aws.amazon.com/AmazonS3/latest/userguide/bucket-key.html) to minimize the KMS costs.

### Client-side encryption

Optionally, bundles can be encrypted on your machine before upload and decrypted after download, so the storage provider only ever sees ciphertext. Encryption is **off by default**: without a key `git-remote-s3` behaves exactly as before. It is turned on by providing a key.

**Setup**

Encryption needs the optional `pyrage` package, installed with the `encryption` extra. Without it everything else works as before, and using a key gives an error that tells you what to install.

```bash
pip install 'git-remote-s3[encryption]'
git-s3 keygen -o ~/.config/git-remote-s3/key    # writes the key with mode 600, never prints it
export GIT_REMOTE_S3_KEY_FILE=~/.config/git-remote-s3/key
git remote add s3 s3://<profile>@<bucket>/<prefix>
git push s3 main
git clone s3://<profile>@<bucket>/<prefix> my-copy
```

Alternatively set `GIT_REMOTE_S3_KEY` to the key string (less safe: it ends up in the process environment). Setting both is an error, and so is an empty key file. A key file readable by group or others is refused.

**Environment variables**

| Variable | Effect |
|---|---|
| `GIT_REMOTE_S3_KEY_FILE` | Path to the key file. Enables encryption. |
| `GIT_REMOTE_S3_KEY` | The key itself. Enables encryption. |
| `GIT_REMOTE_S3_REQUIRE_ENCRYPTION=1` | Strict mode: if no key is configured, `push`, `fetch` and `clone` fail instead of writing or reading plaintext. Set it to make sure plaintext is never sent by accident, for example because the key variable is missing in a shell. Unrecognised values are an error (use `1`, or `0`/unset to disable). It does not apply to `git-lfs-s3`, which is never encrypted. |
| `GIT_REMOTE_S3_ALLOW_PLAINTEXT=1` | Only relevant when a key is set: also accept unencrypted bundles that are already in the remote (for example pushed before you enabled encryption). They are rejected by default, and always in strict mode (`GIT_REMOTE_S3_REQUIRE_ENCRYPTION=1`). The next push with a key replaces them with encrypted ones. |

**The key**: it is an [age](https://age-encryption.org) X25519 secret key (`AGE-SECRET-KEY-1...`). **If you lose it, the data in the bucket cannot be recovered.** Back it up in a password manager, separately from the repository and the bucket credentials. Everyone who needs to push or clone needs the same key. Key rotation is not implemented: to change keys, clone with the old key and push into a new prefix with the new key.

**Format (version 1)**: `"GRS3ENC\n"` (8 bytes magic) + 1 byte format version (`0x01`) + an age v1 stream produced by the [`pyrage`](https://pypi.org/project/pyrage/) library. Every encryption uses a fresh random file key and nonce; the payload is ChaCha20-Poly1305 (AEAD) in 64 KiB chunks, so corruption, tampering and truncation are detected and abort the fetch with `decryption failed`. After decryption the bundle must also contain the commit named in the object key, so an object swapped with another branch's (validly encrypted) bundle is rejected. Objects with an unknown format or version are refused. No cryptography is implemented in this project.

**What is encrypted and what is not**

| Visible to the storage provider | Protected |
|---|---|
| bucket, prefix, branch names (object keys `refs/heads/<branch>/`), `HEAD` content (a branch name), commit SHA of each branch tip (in the object name) | all commit contents, file names, file contents, commit messages, authors, history (the whole bundle) |
| object sizes and timing (approximate repo size, push frequency), number of branches | |
| lock objects `LOCK#.lock`, `PROTECTED#` markers (empty) | |

Limitations and things to know:

- Branch names and tip SHAs are **not** hidden in v1. Hiding them would break `git-s3 doctor`, protected branches and prefix-based listing, so it is left for a later format version.
- A malicious storage provider can still delete objects or roll a branch back to an older (validly encrypted) bundle of the same branch; AEAD does not prevent replay. It cannot forge content.
- `s3+zip://` uploads an unencrypted `repo.zip` and is refused when a key is set. [Git LFS](#lfs) (`git-lfs-s3`) is **not** encrypted.
- Bundles are encrypted from a temporary file on disk: the plaintext bundle exists briefly in the system temp directory and is deleted afterwards, but if the process is killed during a push (for example `kill -9` or power loss) an unencrypted bundle can be left in the temp directory.
- Anything uploaded before enabling encryption (plaintext bundles, `repo.zip`) stays readable to the provider in bucket version history, replicas and backups until those are purged; overwriting the current object does not remove old versions.
- `git-s3 doctor` and the other management commands do not use the key (they only touch object names, `HEAD` and locks, never bundle contents).
- The end to end tests run only against a local S3 mock (moto); behaviour on a real provider, including support for the conditional writes used for locks, is not covered.

### Access control

Access control to the remote is ensured via IAM permissions, and can be controlled at:

- bucket level
- prefix level (you can use prefixes to store multiple repos in the same S3 bucket thus minimizing the setup effort)
- KMS key level

If you store multiple repos in a single bucket but would like to separate permissions to access each repo, you can do so by modifying the resource definitions for the object related action to specify the repo prefix and by adding a condition to the ListBucket action to restrict the operation to matching prefixes (and by consequence the corresponding repo) :

```json
      {
        "Sid": "S3ObjectAccess",
        "Effect": "Allow",
        "Action": [
          "s3:PutObject",
          "s3:GetObject",
          "s3:DeleteObject"
        ],
        "Resource": ["arn:aws:s3:::<BUCKET>/<REPO>/*"]
      },
      {
        "Sid": "S3ListObjects",
        "Effect": "Allow",
        "Action": [
          "s3:ListBucket",
        ],
        "Condition": {
          "StringEquals": {
            "s3:prefix": "<REPO>"
          }
        },
        "Resource": ["arn:aws:s3:::<BUCKET>"]
      },
```

Using the condition key restricts the access operation to the content of the specific repo in the bucket.

## Use S3 remotes

### Create a new repo

S3 remotes are identified by the prefix `s3://` and at the bare minimum specify the name of the bucket. You can also provide a key prefix as in `s3://my-git-bucket/my-repo` and a profile `s3://my-profile@my-git-bucket/myrepo`.

```bash
mkdir my-repo
cd my-repo
git init
git remote add origin s3://my-git-bucket/my-repo
```

You can then add a file, commit and push the changes to the remote:

```bash
echo "Hello" > hello.txt
git add -A
git commit -a -m "hello"
git push --set-upstream origin main
```

The remote HEAD is set to track the branch that has been pushed first to the remote repo. To change the remote HEAD branch, delete the HEAD object `s3://<bucket>/<prefix>/HEAD` and then run `git-remote-s3 doctor s3://<bucket>/<prefix>`.

When you use `s3+zip://` instead of `s3://`, an additional zip archive named `repo.zip` is uploaded next to the `sha.bundle` file. This is for example useful if you want to use the Repo as a S3 Source for AWS CodePipeline, which expects a `.zip` file. The path on S3 when you push to the `main` branch is for example `refs/heads/main/repo.zip`. See [How S3 remote work](#how-s3-remote-work) for more details about the bundle file.

### Clone a repo

To clone the repo to another folder just use the normal git syntax using the s3 URI as remote:

```bash
git clone s3://my-git-bucket/my-repo my-repo-clone
```

### Branches, etc.

Creating branches and pushing them works as normal:

```bash
cd my-repo
git checkout -b new_branch
touch new_file.txt
git add -A
git commit -a -m "new file"
git push origin new_branch
```

All git operations that do not rely on communication with the server should work as usual (eg `git merge`)

### Using S3 remotes for submodules

If you have a repo that uses submodules also hosted on S3, you need to run the following command:

```
git config protocol.s3.allow always
```

Or, to enable globally:

```
git config --global protocol.s3.allow always
```

## Repo as S3 Source for AWS CodePipeline

[AWS CodePipeline](https://aws.amazon.com/codepipeline/) offers an [Amazon S3 source action](https://docs.aws.amazon.com/codepipeline/latest/userguide/integrations-action-type.html#integrations-source-s3)
as location for your source code and application files. But this requires to `upload the source files as a single ZIP file`.
As briefly mentioned in [Create a new repo](#create-a-new-repo), `git-remote-s3` can create and upload zip archives.
When you use `s3+zip` as URI Scheme when you add the remote, `git-remote-s3` will automatically upload an archive that can be used by AWS CodePipeline.

### Archive file location

Let's assume your bucket name is `my-git-bucket` and the repo is called `my-repo`. Run `git remote add origin s3+zip://my-git-bucket/my-repo` to use it as remote.
When you now commit your changes and push to the remote, an additional `repo.zip` file will be uploaded to the bucket.
For example, if you push to the `main` branch (`git push origin main`), the file is available under `s3://my-git-bucket/my-repo/refs/heads/main/repo.zip`.
When you push to a branch called `fix_a_bug` it's available under `s3://my-git-bucket/my-repo/refs/heads/fix_a_bug/repo.zip`.
And if you create and push a tag called `v1.0` it will be `s3://my-git-bucket/my-repo/refs/tags/v1.0/repo.zip`.

### Example AWS CodePipeline source action config

Your AWS CodePipeline Action configuration to trigger when you update your `main` branch:

- Action Provider: `Amazon S3`
- Bucket: `my-git-bucket`
- S3 object key: `my-repo/refs/heads/main/repo.zip`
- Change detection options: `AWS CodePipeline`

Visit [Tutorial: Create a simple pipeline (S3 bucket)](https://docs.aws.amazon.com/codepipeline/latest/userguide/tutorials-simple-s3.html) to learn more about a S3 bucket as source action.

## LFS

To use LFS you need to first install git-lfs. You can refer to the [official documentation](https://git-lfs.com/) on how to do this on your system.

Next, enable the S3 integration in the repo. There are two install modes:

```bash
# Per-remote (recommended; required when other LFS remotes coexist)
git-lfs-s3 install --remote <remote-name>

# Unscoped (back-compat; applies the agent to ALL remotes in the repo)
git-lfs-s3 install
```

`--remote` writes a per-remote scoped configuration so `git-lfs-s3` only fires for that one remote — letting an S3 remote coexist with non-S3 LFS remotes (e.g. GitHub, GitLab) without breaking their LFS push/pull. Use it whenever the repo has more than one remote.

The bare `git-lfs-s3 install` form sets `lfs.standalonetransferagent` globally and is short for:

```bash
git config --add lfs.customtransfer.git-lfs-s3.path git-lfs-s3
git config --add lfs.standalonetransferagent git-lfs-s3
```

`git-lfs-s3 install --remote <name>` instead writes:

```bash
git config remote.<name>.lfsurl https://lfs-alias.git-remote-s3.test/<bucket>/<prefix>
git config lfs.<that-url>.standalonetransferagent git-lfs-s3
git config lfs.customtransfer.git-lfs-s3.path git-lfs-s3
```

The `lfs-alias.git-remote-s3.test` host is a synthetic, never-contacted match key (the `.test` TLD is reserved by RFC 6761 for non-resolvable use). It exists only because git-lfs's URL parser does not natively understand `s3://` URLs and would otherwise fall back to SSH-style endpoint discovery; setting `remote.<name>.lfsurl` short-circuits that path and gives the scoped agent lookup a stable URL to match against.

`lfs.customtransfer.git-lfs-s3.path` is necessarily repo-wide (git-lfs registers transfer adapters globally, not per URL), so `git-lfs-s3` is still listed in the `transfers` array of batch requests sent to other LFS servers. If a server rejects requests naming unknown adapters, set:

```bash
git config lfs.basictransfersonly true
```

which makes git-lfs omit the `transfers` array entirely. This setting is repo-wide and limits other remotes to basic HTTPS transfers; GitHub-style hosts already use these (even over SSH remotes), so only the rare server that speaks exclusively the pure-SSH LFS protocol is affected.

### Creating the repo and pushing

Let's assume we want to store TIFF file in LFS.

```bash
mkdir lfs-repo
cd lfs-repo
git init
git lfs install
git remote add origin s3://my-git-bucket/lfs-repo
git-lfs-s3 install --remote origin
git lfs track "*.tiff"
git add .gitattributes
<put file.tiff in the repo>
git add file.tiff
git commit -a -m "my first tiff file"
git push --set-upstream origin main
```

### Clone the repo

When cloning a repo using the S3 remote for LFS, `git-lfs` can't know how to fetch the files since we have yet to add the configuration.

It involves 2 extra steps.

```bash
% git clone s3://my-git-bucket/lfs-repo lfs-repo-clone
Error downloading object: file.tiff (54238cf): Smudge error: Error downloading file.tiff (54238cfaaaa42dda05da0e12bf8ee3156763fa35296085ccdef63b13a87837c5): batch request: ssh: Could not resolve hostname s3: Name or service not known: exit status 255
...
```

To fix:

```bash
cd lfs-repo-clone
git-lfs-s3 install --remote origin
git reset --hard main
```

## Notes about specific behaviors of Amazon S3 remotes

### Arbitrary Amazon S3 URIs

An Amazon S3 URI for a valid bucket and an arbitrary prefix which does not contain the right structure under it, is considered valid.

`git ls-remote` returns an empty list and `git clone` clones an empty repository for which the S3 URI is set as remote origin.

```
% git clone s3://my-git-bucket/this-is-a-new-repo
Cloning into 'this-is-a-new-repo'...
warning: You appear to have cloned an empty repository.
% cd this-is-a-new-repo
% git remote -v
origin  s3://my-git-bucket/this-is-a-new-repo (fetch)
origin  s3://my-git-bucket/this-is-a-new-repo (push)
```

**Tip**: This behavior can be used to quickly create a new git repo.

### Concurrent writes

Two clients can attempt to push different commits based on the same branch head at the same time. `git-remote-s3` uses per-reference locking and validates the remote state while holding the lock to prevent both writes from succeeding.

#### Per-reference locking

Each push proceeds as follows:

1. It reads the current bundle for the remote ref and verifies that it is an ancestor of the commit being pushed, unless this is an allowed force push.
2. It creates the bundle locally, then attempts to acquire `<prefix>/<ref>/LOCK#.lock` with the S3 `IfNoneMatch="*"` condition.
3. After acquiring the lock, it reads the remote ref again. If another push changed it since step 1, the push fails with `stale remote. Please fetch and retry.` without uploading its bundle.
4. Otherwise, it uploads the new bundle, removes the previous bundle, and releases the lock.

The lock is scoped to one ref, so pushes to different branches do not block each other. Of two concurrent pushes to the same ref, one succeeds; the other either fails to acquire the active lock or, if it acquires the lock after the first push finishes, fails the remote-state validation. The failed client must fetch and retry its push.

Locks are considered stale after 60 seconds by default. Configure this threshold with the `GIT_REMOTE_S3_LOCK_TTL_SECONDS` environment variable. A push that encounters a stale lock deletes it and retries lock acquisition.

To inspect stale locks manually, run `git-s3 doctor <remote> --lock-ttl <seconds>`. Add `--delete-stale-locks` to delete the locks it finds.

#### Multiple branch heads

If one or more clients use an outdated version of `git-remote-s3` without locking protection, simultaneous pushes can still write multiple bundles for the same branch head. All subsequent pushes will fail with the following error:

```
error: dst refspec refs/heads/<branch>> matches more than one
error: failed to push some refs to 's3://<bucket>/<prefix>'
```

To fix this issue, run `git-s3 doctor <remote>`. By default it creates a new branch for every bundle that is not retained. You can then check out those branches locally and merge them into the original branch. To remove the extra bundles instead, specify `--delete-bundle`.

## Manage the Amazon S3 remote

### Delete branches

To remove remote branches that are not used anymore you can use the `git-s3 delete-branch <s3uri> -b <branch_name>` command. This command deletes the bundle object(s) from Amazon S3 under the branch path.

### Protected branches

To protect/unprotect a branch run `git s3 protect <remote> <branch-name>` respectively `git s3 unprotect <remote> <branch-name>`.

## Under the hood

### How S3 remote work

Bundles are stored in the S3 bucket as `<prefix>/<ref>/<sha>.bundle`.

When listing remote ref (eg explicitly via `git ls-remote`) we list all the keys present under the given `<prefix>`.

When pushing a new ref (eg a commit), we get the sha of the ref, we bundle the ref via `git bundle create <sha>.bundle <ref>` and store it to S3 according the schema above.

While holding the per-reference lock, the code verifies that the remote bundle has not changed, uploads the new bundle, and removes the previous bundle. A concurrent push based on a stale remote state is rejected without uploading its bundle. See [Concurrent writes](#concurrent-writes) for details.

### How LFS work

The LFS integration stores the file in the bucket defined by the remote URI, under a key `<prefix>/lfs/<oid>`, where oid is the unique identifier assigned by git-lfs to the file.

If an object with the same key already exists, git-lfs-s3 does not upload it again.

### Debugging

Use `--verbose` flag or set `transfer.verbosity=2` to print debug information when performing git operations:

```bash
git -c transfer.verbosity=2 push origin main
```

For early errors (like credential issues), use the environment variable:

```bash
GIT_REMOTE_S3_VERBOSE=1 git push origin main
```

Logs will be put to stderr.

For LFS operations you can enable and disable debug logging via `git-lfs-s3 enable-debug` and `git-lfs-s3 disable-debug` respectively. Logs are put in `.git/lfs/tmp/git-lfs-s3.log` in the repo.

## Credits

The git S3 integration was inspired by the work of Bryan Gahagan on [git-remote-s3](https://github.com/bgahagan/git-remote-s3).

The LFS implementation benefitted from [lfs-s3](https://github.com/nicolas-graves/lfs-s3) by [@nicolas-graves](https://github.com/nicolas-graves). If you do not need to use the git-remote-s3 transport you should use that project.
