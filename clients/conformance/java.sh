bash clients/java/build.sh
javac --release 17 -cp 'target/java/*' -d target/java/test clients/conformance/Frames.java
adapter=(java -cp 'target/java/*:target/java/test' Frames)
