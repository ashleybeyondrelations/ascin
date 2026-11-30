"""Build a managed candidate with an offline Rust toolchain and a disposable Linux namespace."""
import os
from pathlib import Path
import shutil
import subprocess
import sys

target=Path(os.environ["CARGO_TARGET_DIR"]).resolve()
target.mkdir(parents=True,exist_ok=True)
toolchain=Path(subprocess.check_output(["rustc","--print","sysroot"],text=True).strip()).resolve()
registry=Path(os.environ["CARGO_HOME"])/"registry"
cc=Path(shutil.which("cc") or "/usr/bin/cc").resolve()
args=["/usr/bin/bwrap","--unshare-all","--die-with-parent","--new-session","--clearenv",
      "--ro-bind","/usr","/usr","--symlink","usr/bin","/bin","--symlink","usr/lib","/lib",
      "--symlink","usr/lib64","/lib64","--dev","/dev","--proc","/proc","--tmpfs","/tmp",
      "--dir","/home/build","--dir","/cargo","--ro-bind",str(registry),"/cargo/registry",
      "--ro-bind",str(toolchain),"/rust","--bind",os.getcwd(),"/source",
      "--bind",str(target),"/target","--chdir","/source",
      "--setenv","HOME","/home/build","--setenv","CARGO_HOME","/cargo",
      "--setenv","CARGO_TARGET_DIR","/target","--setenv","CARGO_NET_OFFLINE","true",
      "--setenv","RUST_BACKTRACE","0","--setenv","TMPDIR","/tmp"]
path="/rust/bin:/usr/bin"
if not cc.is_relative_to("/usr"):
    # The project-local Linux compiler is an extracted /usr tree.
    compiler=cc.parents[1]
    args.extend(["--ro-bind",str(compiler),"/compiler","--dir","/native-bin",
                 "--symlink","/compiler/bin/"+cc.name,"/native-bin/cc",
                 "--symlink","/compiler/bin/x86_64-linux-gnu-ar","/native-bin/ar",
                 "--symlink","/compiler/bin/x86_64-linux-gnu-as","/native-bin/as",
                 "--symlink","/compiler/bin/x86_64-linux-gnu-ld.bfd","/native-bin/ld",
                 "--setenv","LD_LIBRARY_PATH","/compiler/lib/x86_64-linux-gnu"])
    path="/native-bin:"+path
if Path("/etc/ssl").exists():
    args.extend(["--ro-bind","/etc/ssl/openssl.cnf","/etc/ssl/openssl.cnf"])
args.extend(["--setenv","PATH",path,"--","/rust/bin/cargo",*sys.argv[1:]])
subprocess.run(args,check=True,timeout=1200)
