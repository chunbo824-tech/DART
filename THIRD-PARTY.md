# Third-party notices / 第三方许可

The MIT license in this repository covers DART's original code. Other distributions retain their own terms. The Windows runtime includes the upstream notices in its notices directory, python/LICENSE.txt, wheel metadata and the plugin archives. See packaging/components.lock.json for artifact digests and provenance.

DART 自有代码使用 MIT。以下运行时、依赖和随附源码保留各自的许可。安装目录中的 notices、python/LICENSE.txt、Python 包元数据、插件压缩包包含相应声明。原始制品摘要见 packaging/components.lock.json。

- CPython 3.13.12 embeddable Windows x64 and bundled libraries, Python Software Foundation license and included notices.
- Node.js 24.21.0, MIT and bundled notices (nodejs/node v24.21.0 LICENSE).
- Temporal Server and SQL tooling 1.33.0, temporalio/temporal, MIT. PostgreSQL v12 schema from that same tag. Temporal Python SDK and transitive wheels include their own license metadata.
- PostgreSQL 17.12, PostgreSQL License. Packaging from @embedded-postgres/windows-x64 17.12.0-beta.19 under MIT. Includes ICU 67, OpenSSL 3, lz4, zstd, zlib and libxml2. The notices directory includes the upstream terms. Copyright notices are preserved for each distribution.
- GNU libiconv 1.15 and gettext runtime 0.19.8 are dynamically linked. Their source archives, build instructions and COPYING.LIB are included under notices and notices/source. They may be replaced with compatible versions. Nothing in DART's license restricts modification, debugging or reverse engineering for that purpose. See https://ftp.gnu.org/gnu/libiconv/ and https://ftp.gnu.org/gnu/gettext/.
- dsh-subagent-bridge, Dogtiti and contributors, and dsh-codex-quota-handoff, chunbo824-tech and contributors, MIT. The latter contains a separately attributed Advisor. See the exact pinned tarballs for LICENSE and PROVENANCE.md.
- The Codex and DeepSeek Harness applications are installed separately by their users. Their software, accounts and credentials are excluded from this distribution.
