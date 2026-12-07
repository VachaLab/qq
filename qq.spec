# -*- mode: python ; coding: utf-8 -*-
from pathlib import Path

from PyInstaller.utils.hooks import collect_submodules, copy_metadata

from qq_scripts import SCRIPTS

datas = []
datas += copy_metadata('readchar')


a = Analysis(
    ['src/main.py'],
    pathex=[],
    binaries=[],
    datas=datas,
    # the commands of qq and the qq scripts are imported by name only when they are used
    # (see `qq_lib.qq` and `src/main.py`), so PyInstaller cannot find them by itself
    hiddenimports=collect_submodules("qq_lib") + collect_submodules("qq_scripts"),
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    excludes=[],
    noarchive=False,
    optimize=0,
)
pyz = PYZ(a.pure)

exe = EXE(
    pyz,
    a.scripts,
    [],
    exclude_binaries=True,
    name='qq',
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=True,
    console=True,
    disable_windowed_traceback=False,
    argv_emulation=False,
    target_arch=None,
    codesign_identity=None,
    entitlements_file=None,
)
coll = COLLECT(
    exe,
    a.binaries,
    a.datas,
    strip=False,
    upx=True,
    upx_exclude=[],
    name='qq',
)

# The qq scripts are run by the qq executable called under their names (see `src/main.py`).
# They get their own directory, which the qq installer puts on PATH only if asked to.
scripts_dir = Path(DISTPATH) / "qq" / "scripts"
scripts_dir.mkdir(exist_ok=True)
for name in SCRIPTS:
    link = scripts_dir / name
    link.unlink(missing_ok=True)
    link.symlink_to(Path("..") / "qq")
