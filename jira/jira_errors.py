class ExportError(Exception):
    """An actionable error suitable for showing without a traceback."""


class JiraHTTPError(ExportError):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status
