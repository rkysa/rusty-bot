# Executed as the same sandbox identity as the operation helper, before upload.
import base64, json, os, stat, sys

try:
    path = json.loads(base64.b64decode(sys.argv[1]))['ledger']
    try:
        os.mkdir(path, 0o700)
    except FileExistsError:
        pass
    # Open without following a final symlink, then change only the opened inode.
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(fd)
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid():
            raise ValueError('unsafe ledger')
        os.fchmod(fd, 0o700)
        info = os.fstat(fd)
        current = os.lstat(path)
        if (stat.S_IMODE(info.st_mode) != 0o700 or not stat.S_ISDIR(current.st_mode)
                or (info.st_dev, info.st_ino) != (current.st_dev, current.st_ino)):
            raise ValueError('unsafe ledger')
    finally:
        os.close(fd)
except Exception:
    # Do not leak paths or other request data in session logs.
    sys.exit(1)
