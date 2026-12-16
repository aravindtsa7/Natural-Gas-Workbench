"""Windows access controls for the Workbench's local credential files."""

import stat

import ntsecuritycon
import pywintypes
import win32api
import win32con
import win32file
import win32security as security
import winerror


def process_user_sid():
    token = security.OpenProcessToken(win32api.GetCurrentProcess(), win32con.TOKEN_QUERY)
    try:
        user, _ = security.GetTokenInformation(token, security.TokenUser)
        return security.ConvertSidToStringSid(user)
    finally:
        token.Close()


PRIVATE_SIDS = frozenset({process_user_sid(), "S-1-5-18", "S-1-5-32-544"})


def private_descriptor(*, directory):
    flags = "OICI" if directory else ""
    aces = "".join(f"(A;{flags};FA;;;{sid})" for sid in sorted(PRIVATE_SIDS))
    return security.ConvertStringSecurityDescriptorToSecurityDescriptor("D:P" + aces, security.SDDL_REVISION_1)


def require_regular_path(path, *, directory):
    info = path.lstat()
    expected_type = stat.S_ISDIR if directory else stat.S_ISREG
    if not expected_type(info.st_mode) or info.st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT:
        raise OSError("Dhan credential storage requires a regular Windows file or directory.")


def verify_private(path, *, directory=False, protected=True):
    require_regular_path(path, directory=directory)
    try:
        descriptor = security.GetNamedSecurityInfo(str(path), security.SE_FILE_OBJECT,
                                                    security.OWNER_SECURITY_INFORMATION | security.DACL_SECURITY_INFORMATION)
    except pywintypes.error:
        raise OSError("Could not verify Windows credential storage permissions.") from None

    acl = descriptor.GetSecurityDescriptorDacl()
    owner = descriptor.GetSecurityDescriptorOwner()
    if (acl is None or owner is None or security.ConvertSidToStringSid(owner) not in PRIVATE_SIDS
            or (protected and not descriptor.GetSecurityDescriptorControl()[0] & security.SE_DACL_PROTECTED)):
        raise OSError("Windows credential storage needs a protected ACL owned by an approved account.")
    grants = set()
    for index in range(acl.GetAceCount()):
        ace = acl.GetAce(index)
        if ace[0][0] != security.ACCESS_ALLOWED_ACE_TYPE:
            raise OSError("Windows credential storage has an unexpected access rule.")
        (_, flags), mask, sid = ace
        if protected and flags & security.INHERITED_ACE:
            raise OSError("Windows credential storage must not inherit access rules.")
        if directory and flags != security.OBJECT_INHERIT_ACE | security.CONTAINER_INHERIT_ACE:
            raise OSError("Windows token cache must pass its private ACL to new files.")
        if mask != ntsecuritycon.FILE_ALL_ACCESS:
            raise OSError("Windows credential storage has an unexpected access mask.")
        grants.add(security.ConvertSidToStringSid(sid))
    if grants != PRIVATE_SIDS:
        raise OSError("Windows credential storage has an unexpected access grant.")


def create_private_directory(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    attributes = pywintypes.SECURITY_ATTRIBUTES()
    attributes.SECURITY_DESCRIPTOR = private_descriptor(directory=True)
    try:
        win32file.CreateDirectory(str(path), attributes)
    except pywintypes.error as exc:
        if exc.winerror != winerror.ERROR_ALREADY_EXISTS:
            raise OSError("Could not create the private Windows token directory.") from None
    verify_private(path, directory=True)


def protect_file(path):
    require_regular_path(path, directory=False)
    acl = private_descriptor(directory=False).GetSecurityDescriptorDacl()
    try:
        security.SetNamedSecurityInfo(str(path), security.SE_FILE_OBJECT,
                                     security.DACL_SECURITY_INFORMATION | security.PROTECTED_DACL_SECURITY_INFORMATION,
                                     None, None, acl, None)
    except pywintypes.error:
        raise OSError("Could not restrict Windows credential file permissions.") from None
    verify_private(path)
