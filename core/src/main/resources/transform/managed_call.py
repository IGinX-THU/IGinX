#
# IGinX - the polystore system with high performance
# Copyright (C) Tsinghua University
# TSIGinX@gmail.com
#
# This program is free software; you can redistribute it and/or
# modify it under the terms of the GNU Lesser General Public
# License as published by the Free Software Foundation; either
# version 3 of the License, or (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
# Lesser General Public License for more details.
#
# You should have received a copy of the GNU Lesser General Public License
# along with this program; if not, write to the Free Software Foundation,
# Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301, USA.
#

import threading as _iginx_threading
from timeout_handler import ThreadWithTimeout as _IGINXThreadWithTimeout


class _IGINXTransformCall:
    """The interpreter owner polls until both worker and interrupt hook exit."""

    def __init__(self, owner, method, data):
        self.task = _IGINXThreadWithTimeout(getattr(owner, method), (data,),
                                          owner=owner, cancel_grace=0.05)
        self.result = self.error = None
        self.done = _iginx_threading.Event()
        self.supervisor = _iginx_threading.Thread(target=self._run,
                                                name="iginx-transform-call", daemon=True)
        self.supervisor.start()

    def _run(self):
        try:
            self.result = self.task.run_with_timeout(None)
        except BaseException as error:
            self.error = error
        finally:
            self.done.set()

    def poll(self):
        self.supervisor.join(0.02)
        return not self.supervisor.is_alive() and self.task.wait(0)

    def cancel(self):
        # Repeated requests cover cancellation racing with the initial worker start.
        self.task.terminate()

    def take_result(self):
        if not self.done.is_set() or not self.task.wait(0):
            raise RuntimeError("Transform Python call is still running")
        if self.error is not None:
            raise self.error
        return self.result
