// Print the CheerLights color, then every change, with Node.js 22 or later (WebSocket is built in; no packages).
//
//   node examples/node.mjs

const FEED = "wss://wss.cheerlights.com";
let retry = 1;

function follow() {
  const feed = new WebSocket(FEED);
  feed.onopen = () => (retry = 1);
  feed.onmessage = (event) => {
    const { color, hex } = JSON.parse(event.data);
    console.log(`${new Date().toISOString()}  ${color} ${hex}`);
  };
  feed.onclose = () => {
    setTimeout(follow, retry * 1000);
    retry = Math.min(retry * 2, 30);
  };
}

follow();
