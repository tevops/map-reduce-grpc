from counter.utils import LoggedClass


class Driver(LoggedClass):

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

    def distribute(self):
        pass

    def collect(self):
        pass