# Q2-SET-14 supplemental OI quantity proof

**Offline pass.**

[UnitsWitness](UnitsWitness.java) used the release candidate's synthetic historical job fixture. The option's lot specification was 65 throughout. Membership in an OI quantity convention is independent of the contract specification. A dated contracts proof was absent at K, introduced at K+1 second, absent again for the K+2 successor, then supplied by a new proof at K+3. The K+4 successor was an explicit portfolio-free history withdrawal. The same underlying data, canonical instrument, archive ID, original revision and mark were pinned throughout the four non-withdrawn requests. These are synthetic history policy versions. No external provider permission was changed.

[Observed results](units.txt) reconcile six input positions, including the duplicate first grant, to five unique parent digests in committed Kafka and SQL. Exactly one selected instrument mark occurred at the fixed interval in each non-withdrawn result. Raw OI remained 100. The qualified contract count and units were null without proof, 100 and 6,500 with either proof. The interval volume remained separately qualified at 530 contracts or 34,450 units. Both prior historical parent and v2 reader bytes were unchanged after withdrawal. Unit assertions were made on the committed financial result because the v2 projection restricts mixed positioning content.

This targeted control used the PostgreSQL test database named `analytics_trigger_test` with a fresh isolated schema. Use a disposable loopback database only. Set `$unitUrl` to its JDBC URL and use the release candidate classes and the same classpath convention described [here](README.md#reproduction).

~~~powershell
javac -proc:none '@candidate.args' -d candidate UnitsWitness.java
java -Xmx290m -XX:ActiveProcessorCount=1 '@candidate.args' "$pkg.UnitsWitness" $unitUrl
~~~
