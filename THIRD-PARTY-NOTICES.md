# Third-Party Notices

Canopy is copyright © 2025-2027 William W. (FolksyPizza) and is licensed under the Canopy User License
(`USER-LICENSE.md`). Each Canopy release also includes the open source software listed below, which is licensed to
you under its own terms and not under the Canopy User License. Nothing in the Canopy User License restricts or limits
any right you have under these licenses.

The full text of each license, and the notices that the licenses require, are in the `licenses` folder of each
release.

## Canopy engine

`engine.jar` is a modified version of Paper (https://github.com/PaperMC/Paper) and Folia
(https://github.com/PaperMC/Folia), licensed under the GNU General Public License, version 3
(`licenses/GPL-3.0.txt`). Its complete corresponding source code, including Canopy's patches and the script that
applies them to the upstream sources, is provided in `engine-source.tar.gz` in the same release. The engine includes
further open source libraries, whose notices are inside `engine.jar` and its source.

## Libraries included in the Canopy jars

These libraries are included in unmodified form in the Canopy backend (`canopy-backend-VERSION.jar`), gateway
(`canopy-gateway-VERSION.jar`) and trust tool (`canopy-trust-VERSION.jar`) as shown. Their classes are not renamed
or obfuscated. License texts are in the release's `licenses` folder.

| Component | Version | License | Included in | License text |
| --- | --- | --- | --- | --- |
| gRPC Java (api, context, core, netty-shaded, protobuf, protobuf-lite, stub, util) | 1.86.0 | Apache License 2.0 | Backend | `Apache-2.0.txt` |
| Netty, included in gRPC Java | 4.2.17 | Apache License 2.0 | Backend | `Apache-2.0.txt`, `NOTICE-netty.txt` |
| netty-tcnative, included in gRPC Java | as included in gRPC Java 1.86.0 | Apache License 2.0 | Backend | `Apache-2.0.txt`, `tomcat-native-LICENSE.txt` |
| BoringSSL, included in netty-tcnative | as included in gRPC Java 1.86.0 | OpenSSL and SSLeay licenses, ISC License | Backend | `BoringSSL-LICENSE.txt` |
| Protocol Buffers for Java | 3.25.5 | BSD 3-Clause License | Backend, Gateway | `protobuf-BSD-3-Clause.txt` |
| Google Common Protos | 2.64.1 | Apache License 2.0 | Backend | `Apache-2.0.txt` |
| Guava, failureaccess, listenablefuture | 33.8.0-jre, 1.0.3 | Apache License 2.0 | Backend | `Apache-2.0.txt` |
| Gson | 2.11.0 | Apache License 2.0 | Backend | `Apache-2.0.txt` |
| Jackson (core, databind, annotations) | 2.18.12 | Apache License 2.0 | Backend, Gateway, Trust tool | `Apache-2.0.txt`, `NOTICE-jackson.txt` |
| FastDoubleParser, included in Jackson | as included in Jackson 2.18.12 | MIT License | Backend, Gateway, Trust tool | `FastDoubleParser-LICENSE.txt`, `FastDoubleParser-ThirdParty-LICENSE.txt` |
| Schubfach, included in Jackson | as included in Jackson 2.18.12 | MIT License | Backend, Gateway, Trust tool | `Schubfach-LICENSE.txt` |
| HikariCP | 5.1.0 | Apache License 2.0 | Backend, Gateway | `Apache-2.0.txt` |
| MariaDB Connector/J | 3.5.11 | GNU Lesser General Public License, version 2.1 | Backend, Gateway | `LGPL-2.1.txt` |
| SLF4J API | 1.7.36 | MIT License | Gateway | `SLF4J-MIT.txt` |
| PerfMark API | 0.27.0 | Apache License 2.0 | Backend | `Apache-2.0.txt` |
| Error Prone annotations, J2ObjC annotations, JSR 305 annotations, JSpecify, Android annotations | 2.51.0, 3.1, 3.0.2, 1.0.0, 4.1.1_r4 | Apache License 2.0 | Backend | `Apache-2.0.txt` |
| Animal Sniffer annotations | 1.28 | MIT License | Backend | `animal-sniffer-MIT.txt` |
| minecraft-data protocol tables (PrismarineJS), in the gateway's `wire` folder | Minecraft 1.21 to 26.3 | MIT License | Gateway | `minecraft-data-MIT.txt` |
| javax.annotation API | 1.3.2 | CDDL 1.0, or GPL 2.0 with the Classpath Exception | Backend | `javax.annotation-CDDL-1.0-or-GPL-2.0-CE.txt` |

## MariaDB Connector/J

MariaDB Connector/J is licensed under the GNU Lesser General Public License, version 2.1. It is included as an
unmodified library in the Canopy backend and gateway jars, under its original package names. You may
replace it with another compatible version of MariaDB Connector/J, including one you have modified, and use the
Canopy jars with that version. If you need help doing so, ask through https://github.com/FolksyPizza/Canopy/issues.
The source code of MariaDB Connector/J is available at https://github.com/mariadb-corporation/mariadb-connector-j.
