cargo build --locked -p volts-ffi
c++ -std=c++17 -Wall -Wextra -Werror -Iclients/cpp clients/conformance/frames.cpp \
  -L"$target/debug" -Wl,-rpath,"$target/debug" -lvolts_ffi -o "$target/sdk-cpp"
adapter=("$target/sdk-cpp")
