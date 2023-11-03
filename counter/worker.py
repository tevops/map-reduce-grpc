from counter.utils import LoggedClass


class Worker(LoggedClass):

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

    def map_input(self):
        self.logger.debug("mapping file")
        pass

    def reduce_input(self):
        self.logger.debug("reducing file")
        pass