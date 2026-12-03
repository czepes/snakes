use super::*;

#[test]
fn disabled_multicast_sends_only_unicast_even_with_available_interfaces() {
    let listener = open_multicast().unwrap();
    listener
        .join_multicast_v4(&MULTICAST_GROUP, &Ipv4Addr::LOCALHOST)
        .unwrap();
    listener.set_nonblocking(false).unwrap();
    listener
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let mut net = Net::open(None, false, Instant::now()).unwrap();
    net.ifaces = vec![Ipv4Addr::LOCALHOST];
    net.send(&Out::Multicast(vec![1]));
    net.send(&Out::Unicast(
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, MULTICAST_PORT),
        vec![2],
    ));
    let port = net.local_port();
    let receive = || {
        let mut buf = [0; MAX_DATAGRAM];
        for _ in 0..512 {
            let (len, from) = listener.recv_from(&mut buf).unwrap();
            if from.port() == port {
                return buf[..len].to_vec();
            }
        }
        panic!("не получен пакет тестового endpoint");
    };
    assert_eq!(receive(), [2], "multicast не должен отправляться");
    net.multicast_on = true;
    assert!(
        net.multicast.is_none(),
        "приёмный сокет не нужен для отправки"
    );
    net.send(&Out::Multicast(vec![3]));
    assert_eq!(receive(), [3]);
}
