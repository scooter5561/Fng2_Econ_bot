import os, sys
import re
import time
import socket

MSG_MAX_LENGTH=166
MSG_SEP_LIST = [b'\n\x00\x00', b'\n\n\x00']

class ECon:
    def __init__ (self, pwd='secret', host='localhost', port=9889):
        s = self.s = socket.create_connection ((host, port))
        s.setblocking(False)
        #self.s.settimeout(10)
        ##s.settimeout (0)
        # raw recv data buffer
        self.raw = ''
        # processed data buffer (lines)
        self.lines_buf = []
        self.pwd=pwd
        self.authed = False

        # authentication
        #print '1st line: %s'%self.getline ()
        #self.sendline (pwd)
        #print 'Answer: %s'%self.getline ()
        #print self.getline ()

    def getline (self):
        while not len (self.lines_buf):
            self.recv ()
        if 'bytes' in str(type(self.raw)):
            return self.lines_buf.pop(0).decode()
        else:
            return self.lines_buf.pop(0)
    def sendline (self, message):
        self.s.send ((message+'\n').encode())
    def recv(self):
        try:
            chunk = self.s.recv(512)
            if not chunk:
                raise ConnectionResetError("ECON socket closed by server")
        except BlockingIOError:
            return
        except Exception as e:
            raise ConnectionError(f"ECON socket error: {e}") from e

        if isinstance(self.raw, str):
            self.raw = self.raw.encode()
        raw = self.raw + chunk
        found = True
        while found:
            found = False
            for sep in MSG_SEP_LIST:
                if sep in raw:
                    line, raw = raw.split(sep, 1)
                    self.lines_buf.append(line)
                    found = True
                    break

        self.raw = raw
    def say (self, msg):
        if 'bytes' in str(type(msg)):
            msg=msg.decode()
        assert self.authed
        # TODO: split at 127 characters to prevent truncating long messages
        # prevent injections such as 
        #   "; ban 0 1440; say "bye guy, see you tomorrow
        # which, injected as a variable for "say", would otherwise result in
        #   say "..."; ban 0 1440; say "bye guy, see you tomorrow"
        msg=msg.replace ('\\', '\\\\"')
        msg=msg.replace ('\n', '\\n')
        msg=msg.replace ('"', '\\"')
        self.sendline ('say "%s"'%msg)
    def broadcast (self, msg):
        assert self.authed
        msg=msg.replace ('"', '\\"')
        self.sendline ('broadcast "%s"'%msg)
    def shuffle_teams (self):
        assert self.authed
        self.sendline ('shuffle-teams')


def main ():
    globals()['econ'] = ECon ()

if __name__ == "__main__":
    try: main ()
    except KeyboardInterrupt: print ("\033[31mLeaving: User typed Ctrl+C.\033[0m")
