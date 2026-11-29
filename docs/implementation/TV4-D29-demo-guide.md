# Huong dan demo TV4-D29

## 1. Bon so can chi
- `term`: epoch bau cu hien tai; tang sau election va khong giam tren cung mot Node.
- `lastLogIndex`: chi so entry cuoi cung co trong log local; co the lon hon commitIndex va khong bam bao da commit.
- `commitIndex`: chi so duoc Raft khang dinh commit; khong duoc giam va toi da 5.
- `matchIndex/nextIndex`: Leader ghi `matchIndex` peer da duoc ACK dung index va dung `nextIndex` cho lan gui tiep theo.

## 2. Thu tu failover
1. Chay bang 5 node o trang thai on dinh, bat nhat 5 lenh va doi ca 5 node dat `commitIndex=5`, `lastApplied=5`.
2. Doc bang truoc khi dung Leader cu; ghi term, commit va matchIndex cua tung peer.
3. Dung Leader cu va cho 4 node con lai bau Leader moi bang election that cua harness.
4. Leader moi tang term, khoi tao lai `matchIndex=0` cho peer, append NO_OP neu con uncommitted old-term entries va commit lai theo current-term rule.
5. Doc bang sau; term tang, committed prefix khong mat, commitIndex khong giam.

## 3. Khi mat quorum
- 5 voter co majority la 3: 2 Node chua du Dieu kien Raft quorum du 3/5.
- Leader van co the ghi entry moi vao local log neu co yeu cau den, nhung chi ACK/luu log va khong chap nhan majority.
- Khong tra `CONFIRMED` vi entry chua commit va chua apply bền vững.
- Khong tu giam quorum; membership van la 5 va policy khong dua "2/5" thanh majority moi.
- Khi khoi phuc du 3 Node, ACK/progress duoc xac lap lai, entry current-term moi duoc commit; entry term cu duoc commit gian tiep khi mot current-term entry commit.

## 4. Cau hoi du doan
1. Tai sao 3/5 la majority: 3 la floor(5/2)+1 va day la nguong chung quorum 5 voter.
2. Entry cua Leader cu chua commit di dau: no chi la suffix lap lai; khi rejoin, AppendEntries xung dot chi truncate suffix chua commit va thay bang suffix cua Leader hop le.
3. Rollback co mat du lieu da commit khong: khong; commit prefix khong duoc ghi de va duoc giu o moi Node sau rollback.
4. Crash giua chung thi sao: term/vote/log persist; commitIndex volatile; restart khoi tao commitFloor tu checkpoint va replay chinh xac cac entry tam apply, khong replay prefix da apply.
5. Sao follower khong dung lastLogIndex lam commit: follower co the co uncommitted suffix khac, nen chi leaderCommit duoc khong khớp local hop le moi advance.
6. Split-brain co xay ra khong: trong may fake/harness khong co hai Leader cung term xac nhan lệnh; partition 3-2 khong cho phia 2/5 commit.

## 5. Khong duoc noi
- Chua co G6 vat ly/5 laptop neu D28/D29 khong co log that tu TV6.
- Fake network va harness khong thay the TCP/PG/5 laptop.
- Khong tuyên bo exactly-once ngoai pham vi test hien co.
- Khong noi nhan PASS neu khong co lenh, evidence va SHA that.
