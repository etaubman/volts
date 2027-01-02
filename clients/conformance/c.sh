cargo build --locked -p volts-ffi
cc -std=c11 -Wall -Wextra -Werror -Icrates/volts-ffi/include clients/conformance/frames.c \
  -L"$target/debug" -Wl,-rpath,"$target/debug" -lvolts_ffi -o "$target/sdk-c"
adapter=("$target/sdk-c")
